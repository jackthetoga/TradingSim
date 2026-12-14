"""
Simulator/Simulator.py

HTML server + real-time replay UI for Databento parquet files:
- MBP-10 (L2 top 10 book)
- trades (time & sales)
- ohlcv-1s (chart)

Run:
  python /Users/zizizink/Documents/TradingProject/Simulator/Simulator.py

Then open:
  http://127.0.0.1:8000
"""

from __future__ import annotations

import os
import functools
import json
import random
import time
import asyncio
import re
import subprocess
import sys
import threading
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

try:
    from zoneinfo import ZoneInfo
except Exception:  # pragma: no cover
    ZoneInfo = None  # type: ignore


APP = FastAPI()

# Vendored browser assets (currently just the pinned Lightweight Charts build). Served locally so
# the charting engine cannot change version underneath a running install and so errors thrown
# inside it are same-origin, and therefore readable, instead of an opaque "Script error.".
STATIC_DIR = Path(__file__).resolve().parent / "static"
if STATIC_DIR.is_dir():
    APP.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

# Config persistence (saved to disk)
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
import market_files  # noqa: E402

CONFIGS_DIR = PROJECT_ROOT / "Configs"
CONFIGS_ALLOWED = {
    "layout": "layout.json",
    "hotkeys": "hotkeys.json",
    "commands": "commands.json",
    "settings": "settings.json",
}

# Default data location (Databento parquet outputs, under TradingData -- see datapaths.py).
# SIM_DATA_DIR overrides it — the main use is pointing the UI at the TRF-cleaned corpus copy
# (databento_out/clean, exported by RCTrader tools/export_clean_tape.py) for visual inspection.
DATA_DIR_DEFAULT = Path(
    os.environ.get("SIM_DATA_DIR", "") or datapaths.DATABENTO_OUT
).expanduser()
LOCAL_TZ_NAME_DEFAULT = "America/New_York"
FIXED_PRICE_SCALE = 1_000_000_000  # legacy: Databento "fixed" price_type uses 1e9 scaling

# Lightweight cache for the data catalog scan (prevents repeated heavy scans on page load / refresh).
_CATALOG_CACHE: Dict[Tuple[str, str, int], Tuple[float, Dict[str, Any]]] = {}
_CATALOG_CACHE_TTL_S = 5.0


def _env_flag(name: str, default: bool) -> bool:
    v = os.environ.get(name)
    if v is None:
        return default
    return v.strip().lower() not in ("0", "false", "no", "off", "")


# Gap-fill sparse OHLCV at load time: forward-fill flat candles (o=h=l=c=prev close, v=0)
# for buckets with no underlying activity, so charts advance continuously instead of
# "freezing" during quiet tape. Interior gaps only (between the first and last real bar).
# Disable with SIM_GAPFILL=0.
GAPFILL_OHLCV = _env_flag("SIM_GAPFILL", True)

# Replay stream: clamp the real (wall-clock) sleep between consecutive events so long dead
# gaps fast-forward instead of pausing the UI for seconds. The playhead timestamp still jumps
# to the true next event time; only the wall-clock wait is compressed. Disable by setting
# SIM_MAX_IDLE_S=0 (or a large number).
try:
    MAX_IDLE_SLEEP_S_DEFAULT = float(os.environ.get("SIM_MAX_IDLE_S", "2.0"))
except Exception:
    MAX_IDLE_SLEEP_S_DEFAULT = 2.0

# Upper bound on the replay speed multiplier. Beyond this the server produces events faster than any
# browser can consume them, which shows up as a frozen UI rather than a fast replay.
MAX_STREAM_SPEED = 1000.0

# Roots that a client-supplied `data_dir` may resolve inside. Every data-reading endpoint accepted an
# arbitrary filesystem path, so a request could enumerate and read any *.parquet on the machine (and
# the error messages echoed absolute paths and column names back to the caller).
DATA_DIR_ALLOWED_ROOTS = tuple(
    p.resolve()
    for p in (
        DATA_DIR_DEFAULT,
        datapaths.DATABENTO_OUT,
        datapaths.DATA_FILES,
        PROJECT_ROOT / "Data",
        *(Path(x).expanduser() for x in os.environ.get("SIM_DATA_ROOTS", "").split(os.pathsep) if x.strip()),
    )
)

# Symbols and days are interpolated straight into filenames, so they are restricted to shapes that
# cannot escape the data directory.
_SYMBOL_RE = re.compile(r"[A-Za-z0-9.\-]{1,16}")
_DAY_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _resolve_data_dir(data_dir: str) -> Path:
    """Resolve a client-supplied data directory, rejecting anything outside the allowed roots."""
    try:
        candidate = Path(data_dir).expanduser().resolve()
    except (OSError, RuntimeError) as e:
        raise ValueError("invalid data_dir") from e
    for root in DATA_DIR_ALLOWED_ROOTS:
        if candidate == root or root in candidate.parents:
            return candidate
    raise ValueError(
        "data_dir is outside the allowed roots. Set SIM_DATA_ROOTS to permit additional locations."
    )


def _validate_symbol(symbol: str) -> str:
    s = str(symbol or "").strip().upper()
    if not _SYMBOL_RE.fullmatch(s):
        raise ValueError("symbol must be 1-16 characters of A-Z, 0-9, '.' or '-'")
    return s


def _validate_day(day: str) -> str:
    d = str(day or "").strip()
    if not _DAY_RE.fullmatch(d):
        raise ValueError("day must be formatted YYYY-MM-DD")
    try:
        datetime.strptime(d, "%Y-%m-%d")
    except ValueError as e:
        raise ValueError("day is not a real calendar date") from e
    return d


def _validate_request_params(symbol: str, day: str, data_dir: str) -> Tuple[str, str, Path]:
    """Validate the three parameters that every data endpoint interpolates into a file path."""
    try:
        return _validate_symbol(symbol), _validate_day(day), _resolve_data_dir(data_dir)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e


INDEX_HTML = r"""
<!doctype html>
<html>
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>Sim Replay: LVL2 + Tape + Chart</title>
  <!--
    TradingView Lightweight Charts, served from Simulator/static rather than a CDN.

    This used to point at an UNVERSIONED unpkg URL, which meant three things. The charting engine
    could change major version underneath a running install with no code change (unpkg re-resolves
    "latest" every 60s, and v5 removed addCandlestickSeries and setMarkers). Any error thrown inside
    a cross-origin script is reported to window.onerror as an opaque "Script error." with no message,
    file or line, so real chart failures were unreadable. And the replay simply had no charts without
    internet. Pinning locally makes the build deterministic and its failures legible.
  -->
  <script src="/static/lightweight-charts.standalone.production.js"></script>
  <style>
    :root {
      --bg: #0b0f14;
      --panel: #111826;
      --fg: #e6edf3;
      --muted: #9aa4b2;
      --grid: #223045;
      --ask: #ff4d4d;
      --bid: #25d366;
      --mid: #e6edf3;
      --warn: #ffcc00;
      --panel2: #0f1723;
      --text: var(--fg);
      --border: var(--grid);
      --focus: #6cb6ff;
    }
    body { margin: 0; background: var(--bg); color: var(--fg); font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, Arial, sans-serif; }
    .topbar { padding: 8px 14px; border-bottom: 1px solid var(--grid); display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }
    .topbar input, .topbar select, .topbar button {
      background: #0f1723; border: 1px solid var(--grid); color: var(--fg); padding: 6px 8px; border-radius: 8px;
    }
    .topbar input[type="date"], .topbar input[type="time"] { color-scheme: dark; font-variant-numeric: tabular-nums; }
    .topbar button { cursor: pointer; }
    .topbar button:disabled { opacity: 0.45; cursor: not-allowed; }
    .topbar button.primary { background: #14304f; border-color: #2f5a8a; }
    .topbar button.danger { background: #3a1820; border-color: #7f2a3a; }
    .topbar button.playing { background: #3a1820; border-color: #7f2a3a; }
    .topbar label { display: inline-flex; gap: 6px; align-items: center; color: var(--muted); font-size: 12px; }
    .topbar .spacer { flex: 0 0 0; }
    /* Status, error and clock shrink (with ellipsis) rather than wrapping the bar onto a second row. */
    .tbRight { display: flex; align-items: center; justify-content: flex-end; flex: 1 1 110px; min-width: 110px; }
    .timeline #status, .timeline #err { flex: 0 1 auto; min-width: 0; max-width: 40%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .timeline #status { font-size: 12px; }
    .tbGroup { display: inline-flex; gap: 4px; align-items: center; }
    .tbSep { width: 1px; align-self: stretch; background: var(--grid); margin: 0 2px; }
    #play { min-width: 84px; font-weight: 800; }
    .clock { flex: 0 0 auto; display: flex; flex-direction: column; align-items: flex-end; line-height: 1.05; font-variant-numeric: tabular-nums; }
    .clockT { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; font-size: 22px; font-weight: 900; color: var(--fg); letter-spacing: 0.5px; }
    .clockD { color: var(--muted); font-size: 11px; }
    .error { color: #ff6b6b; font-size: 12px; }
    #err:not(:empty) { cursor: pointer; }
    .hint { color: var(--muted); font-size: 12px; }

    /* Keyboard focus must be visible everywhere (inputs, buttons, window controls). */
    :focus-visible { outline: 2px solid var(--focus); outline-offset: 1px; }
    button:focus:not(:focus-visible) { outline: none; }

    /* Session picker (searchable replacement for a 250-entry <select>) */
    .sessPick { position: relative; }
    .sessPick input { width: 190px; }
    .sessList { position: absolute; top: calc(100% + 4px); left: 0; width: 340px; max-height: 420px; overflow: auto;
                display: none; z-index: 100001; background: rgba(15,23,35,0.98); border: 1px solid var(--grid);
                border-radius: 10px; box-shadow: 0 20px 60px rgba(0,0,0,0.55); }
    .sessList.open { display: block; }
    .sessHead { position: sticky; top: 0; display: flex; gap: 6px; align-items: center; padding: 6px 8px;
                background: rgba(15,23,35,0.98); border-bottom: 1px solid var(--grid); color: var(--muted); font-size: 11px; }
    .sessHead .wbtn.on { background: #14304f; border-color: #2f5a8a; }
    .sessItem { padding: 6px 10px; cursor: pointer; font-size: 13px; font-variant-numeric: tabular-nums; display: flex; justify-content: space-between; gap: 10px; }
    .sessItem .sessSub { color: var(--muted); font-size: 12px; }
    .sessItem.active, .sessItem:hover { background: rgba(51,161,255,0.16); }
    .sessEmpty { padding: 10px; color: var(--muted); font-size: 12px; }

    /* Timeline scrubber */
    .timeline { display: flex; gap: 10px; align-items: center; padding: 4px 14px; border-bottom: 1px solid var(--grid); font-size: 11px; color: var(--muted); font-variant-numeric: tabular-nums; }
    .timeline input[type="range"] { flex: 1 1 200px; min-width: 120px; accent-color: #2f8aff; }
    .timeline.empty input[type="range"] { opacity: 0.35; }

    /* Toast notifications (fills, rejections, errors) */
    .toasts { position: fixed; right: 14px; bottom: 14px; z-index: 200000; display: flex; flex-direction: column-reverse; gap: 8px; pointer-events: none; }
    .toast { pointer-events: auto; min-width: 240px; max-width: 420px; padding: 9px 12px; border-radius: 10px; font-size: 13px;
             background: rgba(15,23,35,0.97); border: 1px solid var(--grid); border-left-width: 4px; box-shadow: 0 10px 30px rgba(0,0,0,0.5);
             cursor: pointer; animation: toastIn 0.15s ease-out; font-variant-numeric: tabular-nums; }
    .toast.buy { border-left-color: var(--bid); }
    .toast.sell { border-left-color: var(--ask); }
    .toast.error { border-left-color: #ff6b6b; color: #ffb3b3; }
    .toast.info { border-left-color: #2f8aff; }
    .toast .toastSub { color: var(--muted); font-size: 11px; margin-top: 2px; }
    @keyframes toastIn { from { transform: translateY(6px); opacity: 0; } to { transform: none; opacity: 1; } }

    /* Narrow screens: tighter top bar, clock inline. */
    @media (max-width: 1280px) {
      .topbar { gap: 6px; padding: 6px 8px; }
      .topbar label { font-size: 11px; }
      .sessPick input { width: 140px; }
      .clockT { font-size: 18px; }
    }
    @media (prefers-reduced-motion: reduce) {
      .toast, .newsItem.fresh { animation: none !important; }
    }

    .layout { display: grid; grid-template-columns: 420px 1fr; gap: 12px; padding: 12px; }
    .panel { background: var(--panel); border: 1px solid var(--grid); border-radius: 12px; overflow: hidden; }
    .panel h3 { margin: 0; padding: 10px 12px; font-size: 13px; color: var(--muted); border-bottom: 1px solid var(--grid); }
    .panel .content { padding: 10px 12px; }

    .right { display: grid; grid-template-rows: 1fr 420px; gap: 12px; }

    /* LVL2 */
    table.l2 { width: 100%; border-collapse: collapse; font-variant-numeric: tabular-nums; }
    table.l2 th, table.l2 td { font-size: 15px; padding: 4px 8px; border-bottom: 1px solid rgba(34,48,69,0.55); }
    table.l2 th { color: var(--muted); font-weight: 600; }
    table.l2 td { white-space: nowrap; }
    .l2row { height: 26px; }
    .bidx { text-align: right; }
    .askx { text-align: left; }
    .px { width: 88px; }
    .sz { width: 70px; }
    .lvl { width: 34px; color: var(--muted); }
    .meta { margin-top: 8px; color: var(--muted); font-size: 12px; }
    .l2Wrap { position: relative; }
    .l2TopRow { display:flex; justify-content:flex-end; align-items:center; gap:8px; margin-bottom: 8px; }
    .l2Gear { width: 30px; height: 30px; border-radius: 10px; background:#0f1723; border:1px solid var(--grid); color:var(--fg); cursor:pointer; display:flex; align-items:center; justify-content:center; }
    .l2Panel {
      position:absolute; right: 0; top: 0;
      width: 300px; max-width: calc(100% - 8px);
      border: 1px solid var(--grid); border-radius: 12px;
      background: rgba(15,23,35,0.96);
      box-shadow: 0 20px 60px rgba(0,0,0,0.55);
      padding: 10px;
      display:none;
      z-index: 1000;
    }
    .l2PanelTitle { color: var(--muted); font-size: 12px; font-weight: 900; margin-bottom: 8px; }
    .l2ColorsList { display:flex; flex-direction:column; gap: 8px; }
    .l2ColorRow { display:flex; align-items:center; gap: 8px; }
    .l2ColorIdx { color: var(--muted); font-size: 12px; width: 22px; text-align:right; font-variant-numeric: tabular-nums; }
    .l2ColorRow input[type="color"] { width: 44px; height: 30px; padding: 0; border: 1px solid var(--grid); background:#0f1723; border-radius: 10px; }
    .l2PanelBtns { display:flex; flex-wrap:wrap; gap: 8px; margin-top: 10px; }
    .l2Small { color: var(--muted); font-size: 12px; margin-top: 8px; }

    /* Tape */
    /* NOTE: keep tape window id as `tape` (for popout), but the scroll container is `tapeList`. */
    #tape .wbody { display: flex; flex-direction: column; gap: 6px; }
    .tapeBar { display: flex; gap: 8px; align-items: center; color: var(--muted); font-size: 12px; flex: 0 0 auto; }
    .tapeBar input { width: 80px; background: #0f1723; border: 1px solid var(--grid); color: var(--fg); padding: 3px 6px; border-radius: 6px; }
    #tapeList { flex: 1 1 auto; min-height: 80px; overflow: auto; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace; font-size: 14px; background: #000; }
    .tline { padding: 3px 8px; border-bottom: 1px solid rgba(34,48,69,0.35); display: grid; grid-template-columns: minmax(9ch, 1.3fr) minmax(8ch, 1fr) minmax(5ch, 1fr); gap: 10px; background: #000; }
    .tline > div:nth-child(2), .tline > div:nth-child(3) { text-align: right; }
    .tline[hidden] { display: none; }
    .tline .ts { color: inherit; opacity: 0.9; font-weight: 900; }
    /* Keep the same trade classification rules, but move the color to the font (background stays black). */
    .t-ask { color: rgba(37,211,102,0.95); font-weight: 900; }
    .t-bid { color: rgba(255,77,77,0.92); font-weight: 900; }
    .t-mid { color: rgba(200,200,200,0.85); font-weight: 900; }

    /* Chart */
    #chartWrap { height: 560px; }
    #chart { width: 100%; height: 100%; display: block; background: #0b1220; }
    .chartHud { display: flex; gap: 10px; align-items: center; padding: 8px 10px; border-top: 1px solid var(--grid); color: var(--muted); font-size: 12px; }
    .pill { padding: 2px 8px; border-radius: 999px; border: 1px solid var(--grid); background: rgba(0,0,0,0.1); }
  </style>
</head>
<body>
  <div class="topbar" role="toolbar" aria-label="Replay controls">
    <div class="sessPick">
      <input id="catalog" placeholder="Search sessions…" autocomplete="off" spellcheck="false"
             role="combobox" aria-expanded="false" aria-controls="catalogList" aria-label="Search sessions"
             title="Type a symbol or date, then Enter to load"/>
      <div id="catalogList" class="sessList" role="listbox" aria-label="Sessions"></div>
    </div>
    <label>Symbol <input id="symbol" value="MNTS" size="6" spellcheck="false"/></label>
    <label>Date <input id="day" type="date" value="2026-01-05"/></label>
    <label>Time (ET) <input id="tsTime" type="time" step="1" value="09:30:00"/></label>
    <input id="ts" type="hidden" value="2026-01-05 09:30:00"/>
    <button id="load" class="primary" title="Load this symbol at this date and time (Enter)">Load</button>
    <span class="tbSep" aria-hidden="true"></span>
    <div class="tbGroup" role="group" aria-label="Playback">
      <button id="jump-back5" data-jump="-300" title="Back 5 minutes (Alt+Shift+Left)" aria-label="Back 5 minutes">−5m</button>
      <button id="jump-back1" data-jump="-60" title="Back 1 minute (Alt+Left)" aria-label="Back 1 minute">−1m</button>
      <button id="play" class="primary" title="Play / pause (Space)" aria-label="Play">▶ Play</button>
      <button id="jump-fwd1" data-jump="60" title="Forward 1 minute (Alt+Right)" aria-label="Forward 1 minute">+1m</button>
      <button id="jump-fwd5" data-jump="300" title="Forward 5 minutes (Alt+Shift+Right)" aria-label="Forward 5 minutes">+5m</button>
    </div>
    <label title="Replay speed ([ slower, ] faster)">Speed
      <select id="speed">
        <option value="0.5">0.5x</option>
        <option value="1" selected>1x</option>
        <option value="2">2x</option>
        <option value="5">5x</option>
        <option value="10">10x</option>
        <option value="30">30x</option>
        <option value="60">60x</option>
      </select>
    </label>
    <button id="skip-end" title="Jump to the last timestamp in the data">Skip to End</button>
    <button id="next-setup" title="Jump to ~90s before the next setup detected by the newest bot run (N)">Next Setup</button>
    <button id="blind-day" title="Load a random practice day with the ticker and date hidden">Blind Day</button>
    <button id="drills-open" title="Skill drills: blind scenarios built to practise one trading skill, graded">Drills</button>
    <div class="spacer"></div>
    <div class="tbRight">
      <div id="now" class="clock" aria-label="Replay time"></div>
    </div>
  </div>
  <div class="timeline empty" id="timelineBar">
    <span id="timelineStart">--:--:--</span>
    <input type="range" id="timeline" min="0" max="0" step="1" value="0" disabled aria-label="Replay position"/>
    <span id="timelineEnd">--:--:--</span>
    <span id="timelineLbl"></span>
    <div id="status" class="hint" role="status" aria-live="polite"></div>
    <div id="err" class="error" role="alert" title="Click to dismiss"></div>
  </div>

  <div id="workspace"></div>
  <div id="toasts" class="toasts" aria-live="polite"></div>

<script>
// Disk-backed configs (injected by backend). If null, we fall back to localStorage/defaults.
const DISK_LAYOUT = __DISK_LAYOUT__;
const DISK_HOTKEYS = __DISK_HOTKEYS__;
const DISK_COMMANDS = __DISK_COMMANDS__;
const DISK_SETTINGS = __DISK_SETTINGS__;
const APP_INFO = __APP_INFO__;

// ---------------- Windowing (drag/resize/popout) ----------------

// URL params
const QS = new URLSearchParams(location.search);
const POPOUT = QS.get('popout'); // l2 | tape | news | chart-<id> (any window id)

function $(id){ return document.getElementById(id); }

/** Splits "YYYY-MM-DD HH:MM[:SS]" (or "T"-separated) into {day, time:"HH:MM:SS"}; null if unparseable. */
function _splitEtStamp(v){
  const m = String(v || '').trim().match(/^(\d{4}-\d{2}-\d{2})(?:[ T](\d{1,2}):(\d{2})(?::(\d{2}))?)?/);
  if (!m) return null;
  const hh = String(m[2] ?? '0').padStart(2, '0');
  return { day: m[1], time: `${hh}:${m[3] ?? '00'}:${m[4] ?? '00'}` };
}

// The replay code reads and writes one "YYYY-MM-DD HH:MM:SS" string through the hidden #ts input.
// Its value is derived from the Date and Time pickers, so the two can never disagree.
(function bindTsField(){
  const ts = $('ts'), day = $('day'), tm = $('tsTime');
  if (!ts || !day || !tm) return;
  Object.defineProperty(ts, 'value', {
    configurable: true,
    get(){
      let t = tm.value || '00:00:00';
      if (t.length === 5) t += ':00';
      return `${day.value} ${t}`.trim();
    },
    set(v){
      const p = _splitEtStamp(v);
      if (p) { day.value = p.day; tm.value = p.time; }
    },
  });
})();

// ---------------- Session catalog (searchable picker) ----------------
let catalogMap = new Map();
let catalogSort = 'newest'; // newest | symbol

/**
 * Filters and orders catalog sessions for the picker. Every whitespace-separated term must match
 * the symbol, day or label (case-insensitive), so "nct 09-22" narrows to one session.
 */
function _filterSessions(items, query, sort){
  const terms = String(query || '').trim().toLowerCase().split(/\s+/).filter(Boolean);
  const out = (items || []).filter(it=>{
    const hay = `${it.symbol} ${it.day} ${it.label}`.toLowerCase();
    return terms.every(t=> hay.includes(t));
  });
  if (sort === 'symbol') {
    out.sort((a,b)=> String(a.symbol).localeCompare(String(b.symbol)) || String(b.day).localeCompare(String(a.day)));
  } else {
    out.sort((a,b)=> String(b.day).localeCompare(String(a.day)) || String(a.ts).localeCompare(String(b.ts)));
  }
  return out;
}

async function initCatalogDropdown(){
  const inp = $('catalog');
  const list = $('catalogList');
  if (!inp || !list) return;
  inp.placeholder = 'Scanning sessions…';
  catalogMap = new Map();
  let shown = [];
  let active = -1;

  const open = (on)=>{
    list.classList.toggle('open', !!on);
    inp.setAttribute('aria-expanded', on ? 'true' : 'false');
  };
  const render = ()=>{
    shown = _filterSessions(Array.from(catalogMap.values()), inp.value, catalogSort);
    if (active >= shown.length) active = shown.length - 1;
    const head = `<div class="sessHead">
        <span>${shown.length} of ${catalogMap.size}</span><span style="flex:1"></span>
        <span>Sort</span>
        <button class="wbtn ${catalogSort==='newest'?'on':''}" data-sort="newest" type="button">Newest</button>
        <button class="wbtn ${catalogSort==='symbol'?'on':''}" data-sort="symbol" type="button">Symbol</button>
      </div>`;
    const rows = shown.slice(0, 300).map((it, i)=>
      `<div class="sessItem ${i===active?'active':''}" role="option" aria-selected="${i===active}" data-idx="${i}">
        <span><b>${_escHtml(it.symbol)}</b> <span class="sessSub">${_escHtml(it.day)}</span></span>
        <span class="sessSub">${_escHtml(String(it.ts).slice(11, 16))}</span>
      </div>`).join('');
    list.innerHTML = head + (rows || `<div class="sessEmpty">No sessions match “${_escHtml(inp.value)}”.</div>`);
    list.querySelector('.sessItem.active')?.scrollIntoView?.({block: 'nearest'});
  };
  const choose = async (it)=>{
    if (!it) return;
    open(false);
    inp.value = '';
    inp.blur();
    try {
      $('symbol').value = it.symbol;
      $('day').value = it.day;
      $('ts').value = it.ts;
      await doLoad(true);
    } catch (e) {
      setErr(`Failed to load session: ${e?.message ?? e}`);
    }
  };

  inp.addEventListener('focus', ()=>{ if (!inp.readOnly) { render(); open(true); } });
  inp.addEventListener('input', ()=>{ active = 0; render(); open(true); });
  inp.addEventListener('keydown', (e)=>{
    if (e.key === 'ArrowDown') { active = Math.min(shown.length - 1, active + 1); render(); e.preventDefault(); }
    else if (e.key === 'ArrowUp') { active = Math.max(0, active - 1); render(); e.preventDefault(); }
    else if (e.key === 'Enter') { choose(shown[Math.max(0, active)]); e.preventDefault(); }
    else if (e.key === 'Escape') { open(false); inp.blur(); e.preventDefault(); }
  });
  // mousedown (not click) so the choice lands before the input's blur closes the list.
  list.addEventListener('mousedown', (e)=>{
    const sortBtn = e.target.closest?.('[data-sort]');
    if (sortBtn) { e.preventDefault(); catalogSort = sortBtn.getAttribute('data-sort'); render(); return; }
    const row = e.target.closest?.('.sessItem[data-idx]');
    if (row) { e.preventDefault(); choose(shown[Number(row.getAttribute('data-idx'))]); }
  });
  inp.addEventListener('blur', ()=> setTimeout(()=>open(false), 120));

  try {
    const resp = await fetch(`/api/catalog`);
    const data = await resp.json();
    if (!resp.ok){
      inp.placeholder = 'Sessions (catalog error)';
      setErr(String(data?.detail || 'Failed to load catalog'));
      return;
    }
    const items = Array.isArray(data?.items) ? data.items : [];
    for (const it of items){
      const sym = String(it.symbol || '').trim();
      const day = String(it.day || '').trim();
      const ts = String(it.start_et || '').trim();
      const label = String(it.label || '').trim() || `${sym} ${day}`;
      const id = `${sym}__${day}__${Number(it.start_ts_ns ?? 0)}`;
      catalogMap.set(id, {id, symbol: sym, day, ts, label});
    }
    inp.placeholder = `Search ${catalogMap.size} sessions…`;
  } catch (e) {
    inp.placeholder = 'Sessions (catalog error)';
    setErr(`Catalog error: ${e?.message ?? e}`);
  }
}

let zTop = 10;
function bringToFront(win){
  zTop += 1;
  win.style.zIndex = String(zTop);
}

// Hotkey context (set based on focused window)
let activeContext = 'global'; // global | entry | chart | tape | l2
function contextForWindowId(id){
  if (!id) return 'global';
  if (id === 'entry') return 'entry';
  if (id === 'tape') return 'tape';
  if (id === 'l2') return 'l2';
  if (String(id).startsWith('chart-')) return 'chart';
  return 'global';
}

function closeWindow(win){
  if (!win) return;
  const id = String(win.id || '');
  // Charts: remove entirely (do not persist in layout, do not keep DOM node)
  if (id.startsWith('chart-')){
    try {
      const ch = charts?.get?.(id);
      try { if (ch?.sse) { ch.sse.close(); ch.sse = null; } } catch {}
      try { ch?._ro?.disconnect?.(); } catch {}
      // A redraw already queued for this chart would otherwise run against the removed instance.
      try { if (ch?._redraw) { _cancelFrame(ch._redraw); ch._redraw = null; } } catch {}
      try { ch?.tv?.remove?.(); } catch {}
      try { ch?.macdTv?.remove?.(); } catch {}
      if (ch) { ch.tv = null; ch.candleSeries = null; ch.macdTv = null; }
      try { charts?.delete?.(id); } catch {}
    } catch {}
    try { win.remove(); } catch { try { win.parentNode?.removeChild?.(win); } catch {} }
    try { scheduleLayoutSave(); } catch {}
    return;
  }
  // Regular windows: hide, but do not persist any layout state for this "closed" window.
  try { win.style.display = 'none'; } catch {}
  try { win.dataset.closed = '1'; } catch {}
  // Reset to defaults so re-opening doesn't "remember" the last position/size
  try {
    if (win.dataset.defaultX != null) win.style.left = `${Number(win.dataset.defaultX)}px`;
    if (win.dataset.defaultY != null) win.style.top = `${Number(win.dataset.defaultY)}px`;
    if (win.dataset.defaultW != null) win.style.width = `${Number(win.dataset.defaultW)}px`;
    if (win.dataset.defaultH != null) win.style.height = `${Number(win.dataset.defaultH)}px`;
  } catch {}
  try { scheduleLayoutSave(); } catch {}
}

function makeWindow({id, title, x, y, w, h, bodyHtml}){
  const ws = $('workspace');
  const win = document.createElement('div');
  win.className = 'win';
  win.id = id;
  win.style.left = `${x}px`;
  win.style.top = `${y}px`;
  win.style.width = `${w}px`;
  win.style.height = `${h}px`;
  win.style.zIndex = String(++zTop);
  // Remember defaults for "close" behavior (do not remember last position)
  try {
    win.dataset.defaultX = String(x);
    win.dataset.defaultY = String(y);
    win.dataset.defaultW = String(w);
    win.dataset.defaultH = String(h);
  } catch {}
  const safeTitle = _escHtml(title);
  win.setAttribute('role', 'dialog');
  win.setAttribute('aria-label', String(title));
  win.innerHTML = `
    <div class="wtitle" title="Drag to move · double-click to maximize">
      <div class="wlabel">${safeTitle}</div>
      <div class="wbtns">
        <button class="wbtn wicon" data-act="min" title="Minimize" aria-label="Minimize ${safeTitle}">–</button>
        <button class="wbtn wicon" data-act="pop" title="Pop out into a new browser window" aria-label="Pop out ${safeTitle}">⧉</button>
        <button class="wbtn wicon" data-act="close" title="Close" aria-label="Close ${safeTitle}">×</button>
      </div>
    </div>
    <div class="wbody">${bodyHtml}</div>
    <div class="wdragEdge wdragEdgeL" data-drag="edge"></div>
    <div class="wdragEdge wdragEdgeR" data-drag="edge"></div>
    <div class="wresizer" aria-hidden="true"></div>
  `;
  ws.appendChild(win);
  const clampWinToWorkspace = ()=> _clampWinLenient(win);
  // drag
  const bar = win.querySelector('.wtitle');
  bar.addEventListener('dblclick', (e)=>{
    if (e.target && e.target.closest('.wbtns')) return;
    toggleMaximizeWindow(win);
  });
  let dragging=false, sx=0, sy=0, ox=0, oy=0, dragPid=null;
  const startDrag = (e)=>{
    if (e.target && e.target.closest('.wbtns')) return;
    if (e.button != null && e.button !== 0) return;
    dragging=true;
    bringToFront(win);
    dragPid = e.pointerId;
    win.setPointerCapture(e.pointerId);
    sx=e.clientX; sy=e.clientY;
    ox=parseInt(win.style.left,10); oy=parseInt(win.style.top,10);
  };
  bar.addEventListener('pointerdown', startDrag);
  // Chart windows can also be dragged by their side edges (helps prevent losing a chart off-screen).
  win.querySelectorAll('[data-drag="edge"]').forEach(h=>{
    h.addEventListener('pointerdown', startDrag);
  });
  // IMPORTANT: pointer capture is on `win`, so move/up/cancel handlers must be on `win`
  win.addEventListener('pointermove', (e)=>{
    if (!dragging) return;
    if (dragPid != null && e.pointerId !== dragPid) return;
    win.style.left = `${ox + (e.clientX - sx)}px`;
    win.style.top = `${oy + (e.clientY - sy)}px`;
    clampWinToWorkspace();
  });
  const endDrag = (e)=>{
    if (!dragging) return;
    if (dragPid != null && e && e.pointerId !== dragPid) return;
    dragging=false;
    try { if (dragPid != null) win.releasePointerCapture(dragPid); } catch {}
    dragPid=null;
    clampWinToWorkspace();
    try { scheduleLayoutSave(); } catch {}
  };
  win.addEventListener('pointerup', endDrag);
  win.addEventListener('pointercancel', endDrag);
  win.addEventListener('lostpointercapture', ()=>{ dragging=false; dragPid=null; });
  // resize (bottom-right)
  const rz = win.querySelector('.wresizer');
  let resizing=false, rsx=0, rsy=0, ow=0, oh=0, rzPid=null;
  rz.addEventListener('pointerdown', (e)=>{
    resizing=true;
    bringToFront(win);
    rzPid = e.pointerId;
    win.setPointerCapture(e.pointerId);
    rsx=e.clientX; rsy=e.clientY;
    ow=parseInt(win.style.width,10); oh=parseInt(win.style.height,10);
  });
  win.addEventListener('pointermove', (e)=>{
    if (!resizing) return;
    if (rzPid != null && e.pointerId !== rzPid) return;
    win.style.width = `${Math.max(260, ow + (e.clientX - rsx))}px`;
    win.style.height = `${Math.max(200, oh + (e.clientY - rsy))}px`;
    clampWinToWorkspace();
  });
  const endResize = (e)=>{
    if (!resizing) return;
    if (rzPid != null && e && e.pointerId !== rzPid) return;
    resizing=false;
    try { if (rzPid != null) win.releasePointerCapture(rzPid); } catch {}
    rzPid=null;
    clampWinToWorkspace();
    try { scheduleLayoutSave(); } catch {}
  };
  win.addEventListener('pointerup', endResize);
  win.addEventListener('pointercancel', endResize);
  win.addEventListener('lostpointercapture', ()=>{ resizing=false; rzPid=null; });

  // buttons
  win.querySelectorAll('.wbtn').forEach(btn=>{
    btn.addEventListener('click', ()=>{
      const act = btn.getAttribute('data-act');
      if (act === 'close') { closeWindow(win); }
      if (act === 'min') { toggleMinimizeWindow(win); }
      if (act === 'pop') {
        const url = new URL(location.href);
        url.searchParams.set('popout', id);
        url.searchParams.set('symbol', $('symbol')?.value ?? 'MNTS');
        url.searchParams.set('day', $('day')?.value ?? '2026-01-05');
        url.searchParams.set('ts', $('ts')?.value ?? '2026-01-05 09:30:00');
        url.searchParams.set('speed', $('speed')?.value ?? '1');
        window.open(url.toString(), '_blank', 'noopener,noreferrer,width=900,height=700');
      }
    });
  });

  win.addEventListener('mousedown', ()=>{
    bringToFront(win);
    try { activeContext = contextForWindowId(win.id); } catch {}
  });
  return win;
}

// ---------------- Window geometry: keep on screen, tile, presets ----------------
const WIN_MIN_W = 260;
const WIN_MIN_H = 200;
const WIN_TITLE_H = 34;

/** Shrinks a rect to fit W x H and moves it fully inside. */
function _fitRectToBounds(r, W, H){
  const w = Math.max(Math.min(WIN_MIN_W, W), Math.min(Number(r.w) || WIN_MIN_W, W));
  const h = Math.max(Math.min(WIN_MIN_H, H), Math.min(Number(r.h) || WIN_MIN_H, H));
  const x = Math.min(Math.max(0, Number(r.x) || 0), Math.max(0, W - w));
  const y = Math.min(Math.max(0, Number(r.y) || 0), Math.max(0, H - h));
  return { x, y, w, h };
}

/** True when any part of the rect is outside W x H (so some of its controls can't be reached). */
function _rectOutside(r, W, H){
  const x = Number(r.x) || 0, y = Number(r.y) || 0, w = Number(r.w) || 0, h = Number(r.h) || 0;
  return x < 0 || y < 0 || x + w > W || y + h > H;
}

/** n rects filling region {x,y,w,h} in a near-square grid; the last row stretches to fill. */
function _tileRects(n, region, gap = 6){
  const out = [];
  if (!(n > 0)) return out;
  const { x: rx = 0, y: ry = 0, w: W, h: H } = region;
  const cols = Math.max(1, Math.min(n, Math.round(Math.sqrt(n * (W / Math.max(1, H)) / 1.4)) || 1));
  const rows = Math.ceil(n / cols);
  const cellH = (H - gap * (rows - 1)) / rows;
  for (let r = 0; r < rows; r++){
    const inRow = Math.min(cols, n - r * cols);
    const cellW = (W - gap * (inRow - 1)) / inRow;
    for (let c = 0; c < inRow; c++){
      out.push({
        x: Math.round(rx + c * (cellW + gap)),
        y: Math.round(ry + r * (cellH + gap)),
        w: Math.floor(cellW),
        h: Math.floor(cellH),
      });
    }
  }
  return out;
}

const LAYOUT_PRESETS = {
  trading: { label: 'Trading', windows: ['l2', 'tape', 'entry', 'positions', 'orders'] },
  review: { label: 'Review', windows: ['bot', 'history'] },
};

/** Window rects for a preset laid out in W x H: {windows: {id: rect}, charts: [rect...]}. */
function _presetRects(name, W, H, chartCount){
  const g = 6;
  const n = Math.max(1, chartCount);
  if (name === 'review') {
    const cw = Math.round(W * 0.6);
    const rw = W - cw - g;
    const bh = Math.round(H * 0.6);
    return {
      windows: {
        bot: { x: cw + g, y: 0, w: rw, h: bh },
        history: { x: cw + g, y: bh + g, w: rw, h: H - bh - g },
      },
      charts: _tileRects(n, { x: 0, y: 0, w: cw, h: H }, g),
    };
  }
  const lw = Math.round(W * 0.24);
  const rw = Math.round(W * 0.24);
  const mw = W - lw - rw - 2 * g;
  const l2h = Math.round(H * 0.45);
  const eh = Math.round(H * 0.42);
  const ph = Math.round((H - eh - 2 * g) / 2);
  const rx = lw + g + mw + g;
  return {
    windows: {
      l2: { x: 0, y: 0, w: lw, h: l2h },
      tape: { x: 0, y: l2h + g, w: lw, h: H - l2h - g },
      entry: { x: rx, y: 0, w: rw, h: eh },
      positions: { x: rx, y: eh + g, w: rw, h: ph },
      orders: { x: rx, y: eh + g + ph + g, w: rw, h: H - (eh + g + ph + g) },
    },
    charts: _tileRects(n, { x: lw + g, y: 0, w: mw, h: H }, g),
  };
}

function _wsSize(){
  const ws = $('workspace');
  return { W: ws?.clientWidth ?? 0, H: ws?.clientHeight ?? 0 };
}
function _winRect(win){
  return {
    x: parseInt(win.style.left, 10) || 0,
    y: parseInt(win.style.top, 10) || 0,
    w: parseInt(win.style.width, 10) || win.offsetWidth || WIN_MIN_W,
    h: parseInt(win.style.height, 10) || win.offsetHeight || WIN_MIN_H,
  };
}
function _setWinRect(win, r){
  win.style.left = `${Math.round(r.x)}px`;
  win.style.top = `${Math.round(r.y)}px`;
  win.style.width = `${Math.round(r.w)}px`;
  win.style.height = `${Math.round(r.h)}px`;
  _afterWinResize(win);
}
function _afterWinResize(win){
  try {
    const ch = charts?.get?.(win.id);
    if (ch) requestAnimationFrame(()=>{ try { tvResize(ch); } catch {} });
  } catch {}
}
function _winVisible(win){
  return win && win.style.display !== 'none' && win.dataset.closed !== '1';
}

/** Drag-time clamp: part of the window may hang off the sides, but the title bar stays reachable. */
function _clampWinLenient(win){
  const { W, H } = _wsSize();
  if (!(W > 0 && H > 0)) return;
  const r = _winRect(win);
  const x = Math.min(W - 80, Math.max(-(Math.max(0, r.w - 80)), r.x));
  const y = Math.min(H - WIN_TITLE_H, Math.max(0, r.y));
  win.style.left = `${x}px`;
  win.style.top = `${y}px`;
}

/**
 * Moves every window fully into the workspace (shrinking only ones larger than it). Runs on load
 * and on browser resize; dragging uses the looser _clampWinLenient. Returns how many moved.
 */
function ensureWindowsOnScreen(){
  if (POPOUT) return 0;
  const { W, H } = _wsSize();
  if (!(W > 0 && H > 0)) return 0;
  let moved = 0;
  document.querySelectorAll('.win').forEach(win=>{
    if (!_winVisible(win) || win.classList.contains('wmax')) return;
    const r = _winRect(win);
    if (_rectOutside(r, W, H)) {
      _setWinRect(win, _fitRectToBounds(r, W, H));
      moved++;
    }
  });
  return moved;
}

function toggleMinimizeWindow(win){
  if (!win) return;
  if (win.classList.contains('wmax')) toggleMaximizeWindow(win);
  const on = !win.classList.contains('wmin');
  win.classList.toggle('wmin', on);
  const b = win.querySelector('[data-act="min"]');
  if (b) { b.textContent = on ? '▢' : '–'; b.title = on ? 'Restore' : 'Minimize'; }
  if (!on) _afterWinResize(win);
  try { scheduleLayoutSave(); } catch {}
}

function toggleMaximizeWindow(win){
  if (!win) return;
  if (win.classList.contains('wmax')) {
    win.classList.remove('wmax');
    try { _setWinRect(win, JSON.parse(win.dataset.restoreRect || 'null') || _winRect(win)); } catch {}
    delete win.dataset.restoreRect;
  } else {
    if (win.classList.contains('wmin')) toggleMinimizeWindow(win);
    win.dataset.restoreRect = JSON.stringify(_winRect(win));
    const { W, H } = _wsSize();
    win.classList.add('wmax');
    _setWinRect(win, { x: 0, y: 0, w: W, h: H });
    bringToFront(win);
  }
  try { scheduleLayoutSave(); } catch {}
}

function _showWin(win){
  try { delete win.dataset.closed; } catch {}
  win.style.display = 'block';
  win.classList.remove('wmin', 'wmax');
  const b = win.querySelector('[data-act="min"]');
  if (b) { b.textContent = '–'; b.title = 'Minimize'; }
}

/** Tiles every visible window into a grid, keeping their current reading order. */
function tileWindows(){
  const { W, H } = _wsSize();
  const wins = Array.from(document.querySelectorAll('.win')).filter(_winVisible);
  wins.forEach(w=> w.classList.remove('wmin', 'wmax'));
  wins.sort((a,b)=>{ const ra=_winRect(a), rb=_winRect(b); return (ra.y - rb.y) || (ra.x - rb.x); });
  const rects = _tileRects(wins.length, { x: 0, y: 0, w: W, h: H });
  wins.forEach((w, i)=> _setWinRect(w, rects[i]));
  try { scheduleLayoutSave(); } catch {}
  setStatus(`Tiled ${wins.length} windows`);
}

function _removeAllCharts(){
  for (const ch of Array.from(charts.values())) closeWindow(ch.win);
}

async function _createChartsWithRects(tfs, rects){
  const made = [];
  tfs.forEach((tf, i)=>{
    const ch = createChartWindow(tf);
    if (rects[i]) _setWinRect(ch.win, rects[i]);
    tvResize(ch);
    made.push(ch);
  });
  if (loadedStartNs != null) await Promise.all(made.map(ch=> loadChartSnapshot(ch).catch(()=>{})));
  if (!isPaused) { try { restartUnifiedStream(); } catch {} }
  return made;
}

/** Shows only the preset's windows (plus charts) and arranges them to fill the workspace. */
async function applyLayoutPreset(name){
  const p = LAYOUT_PRESETS[name];
  if (!p) return;
  const { W, H } = _wsSize();
  document.querySelectorAll('.win').forEach(win=>{
    if (String(win.id).startsWith('chart-')) return;
    if (p.windows.includes(win.id)) _showWin(win);
    else if (_winVisible(win)) closeWindow(win);
  });
  let chs = Array.from(charts.values());
  if (!chs.length) {
    await _createChartsWithRects(['1m', '10s'], _presetRects(name, W, H, 2).charts);
    chs = Array.from(charts.values());
  }
  const rects = _presetRects(name, W, H, chs.length);
  for (const [id, r] of Object.entries(rects.windows)) {
    const win = $(id);
    if (win) { _setWinRect(win, r); bringToFront(win); }
  }
  chs.forEach((ch, i)=>{ _showWin(ch.win); if (rects.charts[i]) _setWinRect(ch.win, rects.charts[i]); });
  try { scheduleLayoutSave(); } catch {}
  setStatus(`Layout: ${p.label}`);
}

/** Back to the built-in window positions and the default 5m / 1m / 10s charts, fitted to this screen. */
async function resetLayout(){
  document.querySelectorAll('.win').forEach(win=>{
    if (String(win.id).startsWith('chart-')) return;
    _showWin(win);
    _setWinRect(win, {
      x: Number(win.dataset.defaultX), y: Number(win.dataset.defaultY),
      w: Number(win.dataset.defaultW), h: Number(win.dataset.defaultH),
    });
  });
  _removeAllCharts();
  await _createChartsWithRects(DEFAULT_CHART_LAYOUT.map(c=>c.tf), DEFAULT_CHART_LAYOUT);
  ensureWindowsOnScreen();
  try { scheduleLayoutSave(); } catch {}
  setStatus('Layout reset to defaults');
}

const DEFAULT_CHART_LAYOUT = [
  { tf: '5m', x: 12, y: 548, w: 460, h: 520 },
  { tf: '1m', x: 484, y: 548, w: 460, h: 520 },
  { tf: '10s', x: 956, y: 548, w: 460, h: 520 },
];

// Add CSS for windowing
const style = document.createElement('style');
style.textContent = `
  #workspace { position: relative; height: calc(100vh - 58px); overflow: hidden; }
  .win { position: absolute; background: var(--panel); border: 1px solid var(--grid); border-radius: 12px; overflow: hidden; box-shadow: 0 10px 30px rgba(0,0,0,0.35); }
  .wtitle { height: 34px; display: flex; align-items: center; justify-content: space-between; padding: 0 10px; background: rgba(15,23,35,0.85); border-bottom: 1px solid var(--grid); cursor: grab; user-select: none; }
  .wlabel { color: var(--muted); font-size: 12px; font-weight: 700; }
  .wbtns { display: flex; gap: 6px; }
  .wbtn { padding: 4px 8px; border-radius: 8px; background: #0f1723; border: 1px solid var(--grid); color: var(--fg); font-size: 12px; cursor: pointer; }
  .wbtn:disabled { opacity: 0.45; cursor: not-allowed; }
  .wbtn.primary { background: #14304f; border-color: #2f5a8a; }
  .wbtns .wicon { width: 24px; height: 22px; padding: 0; display: inline-flex; align-items: center; justify-content: center; font-size: 13px; line-height: 1; color: var(--muted); }
  .wbtns .wicon:hover { color: var(--fg); background: #16233a; }
  .wbtns .wicon[data-act="close"]:hover { background: #3a1820; border-color: #7f2a3a; }
  .wbody { height: calc(100% - 34px); padding: 10px 12px; overflow: auto; box-sizing: border-box; }
  .win.wmin { height: 34px !important; }
  .win.wmin .wbody, .win.wmin .wresizer, .win.wmin .wdragEdge { display: none !important; }
  .win.wmax .wresizer { display: none; }
  .wlabel { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }

  /* Window picker popover (Windows button) */
  .popPanel { position: fixed; right: 14px; top: 58px; z-index: 99999; display: none; width: 340px; padding: 10px;
              border: 1px solid var(--grid); border-radius: 12px; background: rgba(15,23,35,0.97); box-shadow: 0 10px 30px rgba(0,0,0,0.45); }
  .popPanel.open { display: block; }
  .popHead { display: flex; justify-content: space-between; align-items: center; gap: 10px; margin-bottom: 10px; }
  .popTitle { color: var(--muted); font-weight: 800; font-size: 12px; }
  .popBtns { display: flex; flex-wrap: wrap; gap: 8px; margin: 8px 0 12px; }
  /* Chart-only drag handles on the side edges (prevents losing the chart if title bar goes off-screen). */
  .wdragEdge { position: absolute; top: 34px; bottom: 16px; width: 12px; z-index: 40; display: none; background: transparent; }
  .wdragEdgeL { left: 0; cursor: grab; }
  .wdragEdgeR { right: 0; cursor: grab; }
  .win.chartWin .wdragEdge { display: block; }
  .win.chartWin .wdragEdge:hover { background: rgba(230,237,243,0.04); }
  .wresizer { position: absolute; right: 0; bottom: 0; width: 16px; height: 16px; cursor: nwse-resize;
              background: linear-gradient(135deg, transparent 50%, rgba(230,237,243,0.18) 50%); }
  /* Multi-chart canvases must fill their wrapper; otherwise indicators/volume can be drawn "below" the visible area. */
  .chartWrap { position: relative; flex: 1 1 auto; min-height: 220px; }
  .tvChart { position: absolute; inset: 0; }

  /* Settings */
  .setWrap { display:flex; gap:12px; height:100%; min-height:0; }
  .setNav { width: 170px; flex: 0 0 auto; border-right: 1px solid rgba(34,48,69,0.65); padding-right: 12px; }
  .setNavTitle { color: var(--muted); font-size: 12px; font-weight: 900; margin-bottom: 10px; }
  .setTab { width: 100%; text-align:left; padding: 8px 10px; border-radius: 10px; border: 1px solid var(--grid); background:#0f1723; color: var(--fg); cursor:pointer; font-size:12px; font-weight:900; margin-bottom: 8px; }
  .setTab.on { background:#14304f; border-color:#2f5a8a; }
  .setMain { flex: 1 1 auto; min-width: 0; height: 100%; min-height:0; overflow:hidden; }
  .setPane { height:100%; min-height:0; overflow:auto; }
  .setSection { border: 1px solid rgba(34,48,69,0.55); border-radius: 12px; padding: 10px; background: rgba(15,23,35,0.55); }
  .setRow { display:flex; gap:10px; flex-wrap:wrap; align-items:center; }
  .setRow input, .setRow select, .setRow textarea { background:#0f1723; border:1px solid var(--grid); color:var(--fg); padding:6px 8px; border-radius: 8px; }
  .setRow textarea { width: 100%; min-height: 72px; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace; font-size: 12px; }
  .setHint { color: var(--muted); font-size: 12px; }

  /* Order entry (DAS-like) */
  .entryWrap { display: flex; flex-direction: column; gap: 10px; height: 100%; }
  .entryGrid { display: grid; grid-template-columns: 96px 1fr; gap: 8px 10px; align-items: center; }
  .entryGrid .lbl { color: var(--muted); font-size: 12px; font-weight: 700; }
  .entryGrid input, .entryGrid select {
    width: 100%;
    background: #0f1723;
    border: 1px solid var(--grid);
    color: var(--fg);
    padding: 6px 8px;
    border-radius: 8px;
    font-variant-numeric: tabular-nums;
  }
  .entryGrid input.num { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace; }
  .entryRow2 { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; }
  .entryBtns { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
  .entryBtn { padding: 10px 10px; border-radius: 10px; border: 1px solid var(--grid); cursor: pointer; font-weight: 900; letter-spacing: 0.3px; }
  .entryBuy { background: rgba(37,211,102,0.85); color: #000; border-color: rgba(37,211,102,0.95); }
  .entrySell { background: rgba(255,77,77,0.80); color: #000; border-color: rgba(255,77,77,0.95); }
  .entrySmallBtns { display:flex; gap:8px; flex-wrap:wrap; align-items:center; }
  .entrySmallBtns .wbtn { padding: 4px 8px; }
  .entryHint { color: var(--muted); font-size: 12px; }
  .entryPreview { display:flex; flex-wrap:wrap; gap:6px 14px; font-size:12px; color:var(--muted); font-variant-numeric: tabular-nums; }
  .entryPreview b { color: var(--fg); font-weight: 800; }
  .entryPreview .over { color: #ff6b6b; }
  .entryMsg { min-height: 16px; font-size: 12px; color: #ff6b6b; }
  .entryMsg.ok { color: var(--muted); }
  .entryDisabled { opacity: 0.55; pointer-events: none; }

  /* Positions / Portfolio */
  .posWrap { display:flex; flex-direction:column; gap:10px; height:100%; min-height:0; }
  .posTop { display:flex; align-items:center; justify-content:space-between; gap:10px; }
  .posTitle { color: var(--muted); font-size: 12px; font-weight: 800; letter-spacing: 0.2px; }
  .posGear { width: 30px; height: 30px; border-radius: 10px; background:#0f1723; border:1px solid var(--grid); color:var(--fg); cursor:pointer; display:flex; align-items:center; justify-content:center; }
  .posPanel { display:none; padding:10px; border:1px solid var(--grid); border-radius: 10px; background: rgba(15,23,35,0.85); }
  .posPanel .row { display:flex; flex-wrap:wrap; gap:10px; align-items:center; }
  .posPanel label { color: var(--muted); font-size: 12px; display:flex; gap:6px; align-items:center; }
  .posTable { width:100%; border-collapse: collapse; font-variant-numeric: tabular-nums; }
  .posTable th, .posTable td { font-size: 12px; padding: 6px 8px; border-bottom: 1px solid rgba(34,48,69,0.55); white-space: nowrap; }
  .posTable th { color: var(--muted); font-weight: 800; text-align:left; position: sticky; top: 0; background: rgba(15,23,35,0.95); }
  .posEmpty { color: var(--muted); font-size: 12px; padding: 10px 0; }
  tr.botRow { cursor: pointer; }
  tr.botRow:hover { background: rgba(51,161,255,0.12); }
  .posUp { color: rgba(37,211,102,0.95); font-weight: 800; }
  .posDn { color: rgba(255,77,77,0.95); font-weight: 800; }

  /* Hotkeys */
  .hkWrap { display:flex; flex-direction:column; gap:10px; height:100%; min-height:0; }
  .hkTop { display:flex; gap:10px; align-items:center; flex-wrap:wrap; }
  .hkTop input {
    background: #0f1723; border: 1px solid var(--grid); color: var(--fg); padding: 6px 8px; border-radius: 8px;
    width: 260px;
  }
  .hkTabs { display:flex; gap:6px; flex-wrap:wrap; }
  .hkTab { padding: 6px 10px; border-radius: 10px; border: 1px solid var(--grid); background:#0f1723; color: var(--fg); cursor:pointer; font-size:12px; font-weight:800; }
  .hkTab.on { background:#14304f; border-color:#2f5a8a; }
  .hkBadge { display:inline-flex; align-items:center; gap:6px; padding:2px 8px; border-radius:999px; border:1px solid var(--grid); background: rgba(0,0,0,0.15); color: var(--muted); font-size:12px; font-weight:800; }
  .hkWarn { color: var(--warn); font-weight: 900; }
  .hkOverlay {
    position: fixed; inset: 0; background: rgba(0,0,0,0.55); z-index: 100000;
    display:none; align-items:center; justify-content:center;
  }
  .hkModal {
    width: 520px; max-width: calc(100vw - 40px);
    border: 1px solid var(--grid); border-radius: 14px; background: rgba(15,23,35,0.98);
    box-shadow: 0 20px 60px rgba(0,0,0,0.55);
    padding: 14px;
  }
  .hkModal .title { color: var(--muted); font-size: 12px; font-weight: 900; }
  .hkModal .big { margin-top:10px; font-size: 20px; font-weight: 1000; letter-spacing: 0.3px; }
  .hkModal .small { margin-top:10px; color: var(--muted); font-size: 12px; }

  /* Commands (DAS-like scripting) */
  .cmdWrap { display:grid; grid-template-columns: minmax(150px, 34%) minmax(0, 1fr); gap: 10px; height: 100%; min-height: 0; }
  .cmdNameLbl { display:flex; gap:6px; align-items:center; flex: 1 1 auto; min-width: 0; }
  .cmdNameLbl input { flex: 1 1 auto; min-width: 0; background:#0f1723; border:1px solid var(--grid); color:var(--fg); padding:5px 8px; border-radius:8px; }
  .cmdLeft { display:flex; flex-direction:column; gap:10px; min-height:0; }
  .cmdRight { display:flex; flex-direction:column; gap:10px; min-height:0; overflow:auto; padding-bottom: 6px; }
  .cmdList { flex:1 1 auto; min-height:0; overflow:auto; border:1px solid rgba(34,48,69,0.55); border-radius:10px; }
  .cmdItem { padding:8px 10px; border-bottom:1px solid rgba(34,48,69,0.35); cursor:pointer; }
  .cmdItem:hover { background: rgba(255,255,255,0.03); }
  .cmdItem.on { background: rgba(20,48,79,0.55); }
  .cmdName { font-weight: 900; }
  .cmdSub { color: var(--muted); font-size: 12px; margin-top: 2px; }
  .cmdRow { display:flex; gap:10px; align-items:center; flex-wrap:wrap; }
  .cmdTa {
    flex: 1 1 auto; height: auto; min-height: 120px; width: 100%; box-sizing: border-box; resize: vertical;
    background: #0f1723; border: 1px solid var(--grid); color: var(--fg);
    padding: 10px; border-radius: 10px;
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
    font-size: 12px;
  }
  .cmdBtns { display:flex; gap:10px; align-items:center; flex-wrap:wrap; }
  .badge { display:inline-flex; align-items:center; padding:2px 8px; border-radius:999px; border:1px solid var(--grid); background: rgba(0,0,0,0.15); color: var(--muted); font-size:12px; font-weight:800; }
  .cmdFooter { position: sticky; bottom: 0; background: rgba(15,23,35,0.97); padding-top: 8px; }

  /* Breaking News (replayed catalysts) */
  .newsWrap { display:flex; flex-direction:column; gap:8px; height:100%; min-height:0; }
  .newsTop { display:flex; align-items:center; justify-content:space-between; gap:10px; }
  .newsTitle { color: var(--muted); font-size: 12px; font-weight: 800; letter-spacing: 0.2px; }
  .newsCount { color: var(--muted); font-size: 12px; font-variant-numeric: tabular-nums; }
  .newsList { flex:1 1 auto; min-height:0; overflow:auto; border:1px solid rgba(34,48,69,0.55); border-radius:10px; }
  .newsEmpty { color: var(--muted); font-size: 12px; padding: 12px; }
  .newsItem { padding:8px 10px; border-bottom:1px solid rgba(34,48,69,0.45); cursor:pointer; }
  .newsItem:hover { background: rgba(255,255,255,0.03); }
  .newsItem.fresh { animation: newsFlash 2.2s ease-out 1; }
  @keyframes newsFlash { 0% { background: rgba(255,204,0,0.22); } 100% { background: transparent; } }
  .newsItemHead { display:flex; gap:8px; align-items:baseline; }
  .newsTime { color: var(--warn); font-weight:900; font-size:12px; font-variant-numeric: tabular-nums; white-space:nowrap; }
  .newsHeadline { color: var(--fg); font-weight:800; font-size:13px; line-height:1.25; }
  .newsMeta { color: var(--muted); font-size:11px; margin-top:3px; }
  .newsBody { color: var(--fg); font-size:12px; margin-top:6px; line-height:1.35; display:none; white-space:pre-wrap; }
  .newsItem.open .newsBody { display:block; }
  .newsBody a, .newsMeta a { color:#6cb6ff; }
`;
document.head.appendChild(style);

// ---------------- Replay globals ----------------
let sseBookTape = null;
let sseUnified = null; // single multiplexed stream (book + trades + candles for all chart TFs)
let currentBook = {bids: [], asks: [], ts_event: null};
let playheadNs = null; // authoritative "now" (monotonic; driven by incoming stream events)
let loadedStartNs = null;    // snapshot anchor (requested time)
let isPaused = true;
let lastTapeTsSeen = null;   // for monotonic tape rendering (prevents "time going backwards" on resume/reconnect)
let lastTrade = null;        // last trade seen (for initializing live higher-TF candles)
let sessionStats = { open: null, hi: null, lo: null, pcl: null }; // best-effort quote-like fields

// ---------------- Simulator settings (disk-backed via Configs/settings.json) ----------------
const SIM_SETTINGS_STORAGE_KEY = 'sim-settings-v1';
const SIM_SETTINGS_DEFAULTS = {
  version: 1,
  allowShorting: false,
  buyingPowerEnabled: true,
  buyingPower: 1800,
  // Execution realism: order-routing latency + size-based slippage.
  latencyEnabled: true,
  latencyMs: 150,            // ms between order intent and reaching the market
  slippageEnabled: true,
  slippageTicks: 1,          // base adverse ticks when sweeping past the visible book
  // Costs. Without these a penny scalp on 1000 shares shows +$10 when it is really break-even,
  // which systematically promotes strategies that lose money live.
  feesEnabled: true,
  commissionPerShare: 0.0006, // broker commission, $/share, charged on both sides
  minCommission: 0,           // per-order floor ($); 0 = no floor
  // Regulatory pass-throughs, SELL side only.
  secFeeRate: 0.0000278,      // SEC Section 31 fee on sale principal
  tafPerShare: 0.000166,      // FINRA Trading Activity Fee per share sold
  tafMaxPerOrder: 8.30,       // TAF cap per order
  // Risk rails: once realized P&L for the sitting hits -maxDailyLoss, only orders that REDUCE
  // an existing position are accepted. Real accounts lock out; the sim should too.
  maxDailyLossEnabled: false,
  maxDailyLoss: 100,
  // Chart-reading drill: mask dollar P&L in Positions/History while a position is worked.
  hidePnl: false,
  // Short tone on every fill (the toast shows regardless).
  fillSound: false,
};
let simSettings = null;

function _normalizeSimSettings(obj){
  const out = JSON.parse(JSON.stringify(SIM_SETTINGS_DEFAULTS));
  if (!obj || typeof obj !== 'object') return out;
  if (Number(obj.version || 0) !== 1) return out;
  out.allowShorting = !!obj.allowShorting;
  out.buyingPowerEnabled = (obj.buyingPowerEnabled == null) ? out.buyingPowerEnabled : !!obj.buyingPowerEnabled;
  const bp = Number(obj.buyingPower);
  out.buyingPower = (Number.isFinite(bp) && bp >= 0) ? bp : out.buyingPower;
  out.latencyEnabled = (obj.latencyEnabled == null) ? out.latencyEnabled : !!obj.latencyEnabled;
  const lat = Number(obj.latencyMs);
  out.latencyMs = (Number.isFinite(lat) && lat >= 0) ? lat : out.latencyMs;
  out.slippageEnabled = (obj.slippageEnabled == null) ? out.slippageEnabled : !!obj.slippageEnabled;
  const slip = Number(obj.slippageTicks);
  out.slippageTicks = (Number.isFinite(slip) && slip >= 0) ? slip : out.slippageTicks;
  out.feesEnabled = (obj.feesEnabled == null) ? out.feesEnabled : !!obj.feesEnabled;
  for (const k of ['commissionPerShare','minCommission','secFeeRate','tafPerShare','tafMaxPerOrder','maxDailyLoss']){
    const v = Number(obj[k]);
    if (Number.isFinite(v) && v >= 0) out[k] = v;
  }
  out.maxDailyLossEnabled = (obj.maxDailyLossEnabled == null) ? out.maxDailyLossEnabled : !!obj.maxDailyLossEnabled;
  out.hidePnl = (obj.hidePnl == null) ? out.hidePnl : !!obj.hidePnl;
  out.fillSound = (obj.fillSound == null) ? out.fillSound : !!obj.fillSound;
  return out;
}

function _hidePnl(){
  if (!simSettings) simSettings = loadSimSettings();
  return !!simSettings.hidePnl;
}

/** Total realized P&L (net of fees) across every symbol this sitting. */
function _dayRealizedTotal(){
  let tot = 0;
  for (const p of positions.values()){
    const r = Number(p?.realized);
    if (Number.isFinite(r)) tot += r;
  }
  return tot;
}

/**
 * Daily max-loss lockout. Returns a rejection reason, or null if the order may proceed.
 *
 * Once realized P&L breaches the cap, only orders that REDUCE an existing position pass: you can
 * always get flat, but you cannot add risk. Checked at placement (resting orders placed before the
 * breach still fill; a broker lockout behaves the same way).
 */
function _dailyLossLockout(symbol, side, qty){
  if (!simSettings) simSettings = loadSimSettings();
  if (!simSettings.maxDailyLossEnabled) return null;
  const cap = Number(simSettings.maxDailyLoss);
  if (!Number.isFinite(cap) || cap <= 0) return null;
  const realized = _dayRealizedTotal();
  if (realized > -cap) return null;
  const pos = positions.get(String(symbol || '').toUpperCase());
  const sh = Number(pos?.shares ?? 0);
  const q = Math.floor(Number(qty));
  const reduces = (String(side).toUpperCase() === 'BUY') ? (sh < 0 && q <= -sh) : (sh > 0 && q <= sh);
  if (reduces) return null;
  return `daily max loss hit (realized ${realized.toFixed(2)} <= -${cap.toFixed(0)}); only closing orders allowed`;
}

function _feesEnabled(){
  if (!simSettings) simSettings = loadSimSettings();
  return !!simSettings.feesEnabled;
}

/**
 * Round-turn cost of a single fill, in dollars.
 *
 * Commission applies to both sides; the SEC Section 31 fee and the FINRA TAF are sell-side only.
 * The TAF cap is documented per ORDER but applied per fill here -- a deliberate simplification that
 * errs toward slightly overstating cost, which is the safe direction for a practice account.
 */
function _feesForFill(side, qty, price){
  if (!_feesEnabled()) return 0;
  if (!simSettings) simSettings = loadSimSettings();
  const q = Math.floor(Number(qty));
  const px = Number(price);
  if (!Number.isFinite(q) || q <= 0 || !Number.isFinite(px) || px <= 0) return 0;

  let fee = Math.max(q * Number(simSettings.commissionPerShare || 0), Number(simSettings.minCommission || 0));
  if (String(side || '').toUpperCase() === 'SELL') {
    fee += (q * px) * Number(simSettings.secFeeRate || 0);
    fee += Math.min(q * Number(simSettings.tafPerShare || 0), Number(simSettings.tafMaxPerOrder || Infinity));
  }
  return Number.isFinite(fee) ? fee : 0;
}

function loadSimSettings(){
  try {
    if (typeof DISK_SETTINGS !== 'undefined' && DISK_SETTINGS && typeof DISK_SETTINGS === 'object') {
      return _normalizeSimSettings(DISK_SETTINGS);
    }
    const raw = localStorage.getItem(SIM_SETTINGS_STORAGE_KEY);
    const parsed = raw ? JSON.parse(raw) : null;
    return _normalizeSimSettings(parsed);
  } catch {
    return JSON.parse(JSON.stringify(SIM_SETTINGS_DEFAULTS));
  }
}

function saveSimSettings(){
  if (!simSettings) return;
  try { localStorage.setItem(SIM_SETTINGS_STORAGE_KEY, JSON.stringify(simSettings)); } catch {}
  try { scheduleConfigSave('settings', simSettings); } catch {}
}

function _allowShorting(){
  if (!simSettings) simSettings = loadSimSettings();
  return !!simSettings.allowShorting;
}

function _buyingPowerEnabled(){
  if (!simSettings) simSettings = loadSimSettings();
  return !!simSettings.buyingPowerEnabled;
}

function _buyingPower(){
  if (!simSettings) simSettings = loadSimSettings();
  const bp = Number(simSettings.buyingPower);
  return (Number.isFinite(bp) && bp >= 0) ? bp : 0;
}

// ---------------- Execution realism: latency + slippage ----------------
function _latencyMs(){
  if (!simSettings) simSettings = loadSimSettings();
  const v = Number(simSettings.latencyMs);
  return (Number.isFinite(v) && v >= 0) ? v : 0;
}
function _latencyEnabled(){
  if (!simSettings) simSettings = loadSimSettings();
  return !!simSettings.latencyEnabled && _latencyMs() > 0;
}
function _latencyNs(){ return Math.round(_latencyMs() * 1e6); }

function _slippageEnabled(){
  if (!simSettings) simSettings = loadSimSettings();
  return !!simSettings.slippageEnabled;
}
function _slippageTicks(){
  if (!simSettings) simSettings = loadSimSettings();
  const v = Number(simSettings.slippageTicks);
  return (Number.isFinite(v) && v >= 0) ? v : 0;
}
// US-equity minimum price increment (sub-dollar names trade in 1/100c).
function _tickFor(px){ return (Number(px) >= 1) ? 0.01 : 0.0001; }

// Two prices are "the same" if they are within half a tick. Prices are floats, so exact equality
// is unreliable -- especially for sub-dollar names quoted to 4 decimals.
function _samePx(a, b){
  const x = Number(a), y = Number(b);
  if (!Number.isFinite(x) || !Number.isFinite(y)) return false;
  return Math.abs(x - y) < (_tickFor(y) / 2);
}

// Is the replay actively streaming (so simulated market time is advancing)?
function _replayLive(){ return (typeof isPaused !== 'undefined') ? !isPaused : false; }

// Latency gate: an order can only interact with the market once the playhead
// reaches its eligibility time (intent + routing latency). When the replay is
// not streaming, time can't advance, so orders are treated as immediately live.
function _orderActivated(order){
  const elig = Number(order?.eligibleAtNs);
  if (!Number.isFinite(elig)) return true;
  const ph = Number(playheadNs);
  if (!Number.isFinite(ph)) return true;
  return ph >= elig;
}

// Eligibility timestamp for an order given its intent time.
function _eligibleAtNs(intentNs){
  const t = Number(intentNs);
  if (!Number.isFinite(t)) return null;
  return (_replayLive() && _latencyEnabled()) ? (t + _latencyNs()) : t;
}

function _wouldGoShort(symbol, side, qty, opts){
  const sym = String(symbol || '').toUpperCase();
  const s = String(side || '').toUpperCase();
  const q = Math.floor(Number(qty));
  if (!sym || !Number.isFinite(q) || q <= 0) return false;
  if (s !== 'SELL') return false;
  const pos = positions?.get?.(sym);
  const sh = Number(pos?.shares ?? 0);
  if (!Number.isFinite(sh)) return true;
  // Working SELL orders must be counted too: checking each order against the CURRENT position
  // alone let N separate sells each pass individually, then all rest and all fill, taking the
  // account short even with shorting disabled.
  const excludeId = opts?.excludeOrderId ?? null;
  let working = 0;
  if (opts?.countWorking !== false) {
    for (const o of orders.values()){
      if (!o || o.id === excludeId) continue;
      if (String(o.symbol).toUpperCase() !== sym) continue;
      if (String(o.side).toUpperCase() !== 'SELL') continue;
      if (o.status !== 'open' && o.status !== 'partial') continue;
      if (o.cancelledAtNs != null) continue;
      working += Math.max(0, _orderRemaining(o));
    }
  }
  return (sh - working - q) < 0;
}

/**
 * The type an order behaves as RIGHT NOW.
 *
 * `order.type` is immutable for the life of the order so that a rewind can reconstruct state.
 * A triggered STOP acts as MKT and a triggered STOPLMT acts as LMT, but we derive that from the
 * `triggered` flag instead of overwriting `type` -- overwriting destroyed the information needed
 * to un-trigger an order when the replay clock moved back before its trigger.
 */
function _effectiveType(order){
  const t = String(order?.type || '').toUpperCase();
  if (!order?.triggered) return t;
  if (t === 'STOP') return 'MKT';
  if (t === 'STOPLMT') return 'LMT';
  return t;
}

function _currentAskPx(){
  const a = Number(currentBook?.asks?.[0]?.[0]);
  if (Number.isFinite(a) && a > 0) return a;
  const lastPx = Number(lastTrade?.price);
  if (Number.isFinite(lastPx) && lastPx > 0) return lastPx;
  return null;
}

function _estimateBuyPxForOrder(orderType, limitPx, stopPx){
  const t = String(orderType || '').toUpperCase();
  if (t === 'LMT' || t === 'STOPLMT') {
    const lim = Number(limitPx);
    return (Number.isFinite(lim) && lim > 0) ? lim : null;
  }
  if (t === 'STOP') {
    const stp = Number(stopPx);
    return (Number.isFinite(stp) && stp > 0) ? stp : _currentAskPx();
  }
  // MKT and unknown: best-effort current ask/last
  return _currentAskPx();
}

function _calcLongSharesAfterFill(prevShares, buyQty){
  const prev = Number(prevShares || 0);
  const q = Math.floor(Number(buyQty));
  if (!Number.isFinite(prev) || !Number.isFinite(q)) return null;
  const next = prev + q;
  const curLong = Math.max(0, prev);
  const nextLong = Math.max(0, next);
  return { curLong, nextLong, deltaLong: Math.max(0, nextLong - curLong) };
}

function _openBuyNotional(sym, excludeOrderId){
  // Conservative: sum remaining BUY order notional using their own limit/stop/current ask estimate.
  const symbol = String(sym || '').toUpperCase();
  if (!symbol) return 0;
  let sum = 0;
  for (const o of orders.values()){
    if (!o) continue;
    // When re-checking an order that is already resting (e.g. a stop at trigger time), exclude it
    // or its notional is counted twice -- once here and once as the incremental `add` below.
    if (excludeOrderId != null && o.id === excludeOrderId) continue;
    if (String(o.symbol).toUpperCase() !== symbol) continue;
    if (o.status !== 'open' && o.status !== 'partial') continue;
    if (o.cancelledAtNs != null) continue;
    if (String(o.side).toUpperCase() !== 'BUY') continue;
    const rem = _orderRemaining(o);
    if (rem <= 0) continue;
    const px = _estimateBuyPxForOrder(o.type, o.limitPx, o.stopPx);
    if (px == null) continue;
    sum += rem * px;
  }
  return Number.isFinite(sum) ? sum : 0;
}

function _longNotional(sym){
  const symbol = String(sym || '').toUpperCase();
  if (!symbol) return 0;
  const pos = positions?.get?.(symbol);
  const sh = Number(pos?.shares ?? 0);
  if (!Number.isFinite(sh)) return 0;
  const longSh = Math.max(0, sh);
  if (longSh <= 0) return 0;
  const px = _currentAskPx();
  if (px == null) return 0;
  return longSh * px;
}

function _wouldExceedBuyingPowerOnBuy({ symbol, qty, type, limitPx, stopPx, excludeOrderId }){
  if (!_buyingPowerEnabled()) return { ok: true };
  const sym = String(symbol || '').toUpperCase();
  const q = Math.floor(Number(qty));
  if (!sym || !Number.isFinite(q) || q <= 0) return { ok: true };

  const pos = positions?.get?.(sym);
  const prevSh = Number(pos?.shares ?? 0);
  const shCalc = _calcLongSharesAfterFill(prevSh, q);
  if (!shCalc) return { ok: true };
  if (shCalc.deltaLong <= 0) return { ok: true }; // covering short or flat->less flat

  const px = _estimateBuyPxForOrder(type, limitPx, stopPx);
  if (px == null) return { ok: false, reason: 'Buying power check needs a price (book/last or limit/stop)' };

  const curLong = _longNotional(sym);
  const openBuys = _openBuyNotional(sym, excludeOrderId);
  const add = shCalc.deltaLong * px;
  const total = curLong + openBuys + add;
  const bp = _buyingPower();
  if (total > bp + 1e-9) {
    return { ok: false, reason: `Buying power exceeded: est $${total.toFixed(2)} > limit $${bp.toFixed(2)}` };
  }
  return { ok: true };
}

// Perf: coalesce bursty SSE events into a single render per animation frame.
//
// Books and trades share ONE ordered queue. They used to be split into a single-slot `_pendingBook`
// plus a trade array, and the book was applied BEFORE the trades were iterated -- so every trade in
// a frame was classified and filled against a book snapshot timestamped after it. That is lookahead
// on the fill path, and during a burst it spanned seconds. Keeping arrival order and advancing
// `currentBook` only as each book event is reached makes each fill see the book of its own moment.
let _pendingEvents = [];     // ordered: {k:'b'|'t', m}
let _pendingMaxTs = null;
let _replayFlush = null;     // frame handle from _requestFrame, or null when nothing is scheduled
const MAX_TAPE_RENDER_PER_FRAME = 120; // render cap; prevents DOM blowups during intense bursts
const MAX_EVENTS_PROCESS_PER_FRAME = 2000; // processing cap; prevents long JS tasks during bursts
// When frames are starved nothing paints, so a long JS task has no visible cost -- and a hidden
// tab's timers are clamped to roughly one wake per second, so each wake has to be able to clear a
// full second of stream at any speed or the queue falls behind for good.
const MAX_EVENTS_PROCESS_PER_FLUSH_STARVED = 20000;
// Hard ceiling on the queue. requestAnimationFrame does not fire in a background tab while the SSE
// stream keeps delivering, so without a cap the queue grew without bound and, on refocus, replayed
// a multi-minute backlog against stale state.
const MAX_PENDING_EVENTS = 20000;
let _droppedEvents = 0;

// ---- frame scheduling with a timer backstop ----
//
// Every per-frame job in this page (replay flush, chart redraws, trading tables) used to hang off a
// bare requestAnimationFrame. rAF stops firing whenever the browser decides the page is not worth
// painting: a background tab, a minimised or fully occluded window, a webview scrolled off screen.
// `document.hidden` is NOT a reliable signal for that -- an occluded window can report "visible"
// while its frames are frozen -- so gating a fallback on it left the same hole. Meanwhile the SSE
// stream keeps delivering and candle messages keep advancing the clock, so the time moved on while
// the book, tape, fills and chart all sat still, and on refocus everything lurched forward at once.
//
// Arm both a rAF and a timer; whichever fires first runs the job and cancels the other. On a healthy
// visible page the rAF wins every time and the timer is cleared for the price of one setTimeout.
// When frames are starved the timer keeps the job running (the browser may throttle it to ~1 Hz in
// a hidden tab, which is fine). The callback is told which path fired so it can size its work:
// with no frame to protect, a starved flush may process a much bigger batch.
const FRAME_FALLBACK_MS = 250;

function _requestFrame(cb){
  const h = { raf: 0, timer: 0, done: false };
  const run = (starved)=>{
    if (h.done) return;
    h.done = true;
    if (h.raf) { try { cancelAnimationFrame(h.raf); } catch {} h.raf = 0; }
    if (h.timer) { try { clearTimeout(h.timer); } catch {} h.timer = 0; }
    cb(starved);
  };
  h.raf = requestAnimationFrame(()=>{ h.raf = 0; run(false); });
  h.timer = setTimeout(()=>{ h.timer = 0; run(true); }, FRAME_FALLBACK_MS);
  return h;
}

function _cancelFrame(h){
  if (!h) return;
  h.done = true;
  if (h.raf) { try { cancelAnimationFrame(h.raf); } catch {} h.raf = 0; }
  if (h.timer) { try { clearTimeout(h.timer); } catch {} h.timer = 0; }
}

function _enqueueReplayEvent(kind, m){
  if (_pendingEvents.length >= MAX_PENDING_EVENTS) {
    // Drop the oldest: the newest state is what matters for a UI that has fallen behind.
    _pendingEvents.shift();
    _droppedEvents++;
    if (_droppedEvents % 1000 === 1) {
      try { setStatus(`Falling behind: dropped ${_droppedEvents} events (speed too high for this tab)`); } catch {}
    }
  }
  _pendingEvents.push({k: kind, m});
  const ts = Number(m?.ts_event);
  if (Number.isFinite(ts)) _pendingMaxTs = (_pendingMaxTs == null) ? ts : Math.max(Number(_pendingMaxTs), ts);
  _scheduleReplayFlush();
}

function _scheduleReplayFlush(){
  if (_replayFlush) return;
  _replayFlush = _requestFrame((starved)=>{ _replayFlush = null; _flushReplay(starved); });
}

function _flushReplay(starved = false){
  const events = _pendingEvents;
  const maxTs = _pendingMaxTs;
  _pendingEvents = [];
  _pendingMaxTs = null;

  let remainder = [];
  let proc = events;
  const cap = starved ? MAX_EVENTS_PROCESS_PER_FLUSH_STARVED : MAX_EVENTS_PROCESS_PER_FRAME;
  if (events.length > cap) {
    proc = events.slice(0, cap);
    remainder = events.slice(cap);
  }

  const renderedTrades = [];
  let sawBook = false;
  let lastProcTs = null;

  for (let i=0; i<proc.length; i++){
    const ev = proc[i];
    if (!ev || !ev.m) continue;
    const m = ev.m;
    const ts = Number(m.ts_event);
    if (Number.isFinite(ts)) lastProcTs = ts;

    if (ev.k === 'b') {
      // Advance the book in order. Fills for later trades in this same frame now see it.
      currentBook = m;
      sawBook = true;
      continue;
    }

    // Guard against rewinds (e.g., resume from an older playhead) which makes the tape "jump backwards".
    if (lastTapeTsSeen != null && m.ts_event < lastTapeTsSeen) continue;
    lastTapeTsSeen = m.ts_event;
    lastTrade = m;
    try { maybeTriggerStopsFromTrade(m); } catch {}
    try { maybeFillFromTrade(m); } catch {}
    // drive charts' in-progress bar close/high/low/volume in real-time
    try {
      for (const ch of charts.values()) {
        updateChartFromTrade(ch, Number(m.ts_event), Number(m.price), Number(m.size));
      }
    } catch {}
    renderedTrades.push(m);
  }

  if (sawBook) renderL2(currentBook);
  if (renderedTrades.length) {
    const slice = renderedTrades.slice(-MAX_TAPE_RENDER_PER_FRAME);
    slice.reverse(); // newest-first for appendTapeBatch
    appendTapeBatch(slice);
  }

  // Trading UI refresh once per frame (positions / working orders / etc.)
  if (sawBook || renderedTrades.length) {
    try { maybeFillOrders(); } catch {}
    _scheduleTradingRender();
  }

  // If we still have backlog, continue next frame to avoid freezing the UI.
  if (remainder.length) {
    _pendingEvents = remainder.concat(_pendingEvents);
    _pendingMaxTs = maxTs; // keep the "true" max so the final frame can advance playhead fully
    // Advance playhead only to what we actually processed so state stays consistent.
    if (lastProcTs != null) updatePlayhead(lastProcTs);
    _scheduleReplayFlush();
    return;
  }

  if (maxTs != null) updatePlayhead(maxTs);
}

// Coalesce the three trading tables into one render per frame. _recordFill used to rebuild all
// three (each an innerHTML rebuild of the whole dataset) on every fill, so one market order
// sweeping ten levels triggered thirty full rebuilds -- on the hot path during bursts.
let _tradingRenderFrame = null;
function _scheduleTradingRender(){
  if (_tradingRenderFrame) return;
  _tradingRenderFrame = _requestFrame(()=>{
    _tradingRenderFrame = null;
    try { renderPositions(); } catch {}
    try { renderHistory(); } catch {}
    try { renderOpenOrders(); } catch {}
  });
}

// Cross-tab control sync (popouts): pause/play/load in one tab controls the others.
const TAB_ID = Math.random().toString(36).slice(2);
const BC = ('BroadcastChannel' in window) ? new BroadcastChannel('sim-replay') : null;
let _suppressBroadcast = false;

function _broadcast(msg){
  if (_suppressBroadcast) return;
  const full = Object.assign({tab: TAB_ID, at: Date.now()}, msg);
  try { BC?.postMessage(full); } catch {}
  try { localStorage.setItem('sim-replay-msg', JSON.stringify(full)); } catch {}
}

async function _handleExternalControl(msg){
  if (!msg || msg.tab === TAB_ID) return;
  if (!msg.cmd) return;
  _suppressBroadcast = true;
  try {
    if (msg.symbol) $('symbol').value = msg.symbol;
    if (msg.day) $('day').value = msg.day;
    if (msg.ts) $('ts').value = msg.ts;
    if (msg.speed) $('speed').value = msg.speed;
    if (msg.playheadNs != null) {
      // accept the external playhead only if it advances us
      updatePlayhead(msg.playheadNs);
    }
    if (msg.cmd === 'pause') {
      doPause(false);
    } else if (msg.cmd === 'load') {
      await doLoad(false);
    } else if (msg.cmd === 'play') {
      await doPlay(false);
    }
  } finally {
    _suppressBroadcast = false;
  }
}

if (BC) {
  BC.onmessage = (ev)=>_handleExternalControl(ev.data);
}
window.addEventListener('storage', (ev)=>{
  if (ev.key !== 'sim-replay-msg' || !ev.newValue) return;
  try { _handleExternalControl(JSON.parse(ev.newValue)); } catch {}
});

function updatePlayhead(ns){
  if (ns == null) return;
  const v = Number(ns);
  if (!Number.isFinite(v)) return;
  if (playheadNs == null || v > playheadNs) {
    playheadNs = v;
    // Perf: throttle "Now" label updates (Intl formatting + layout) during bursts.
    // Only refresh if we crossed into a new second.
    const sec = Math.floor(playheadNs / 1e9);
    if (updatePlayhead._lastSec == null || sec !== updatePlayhead._lastSec) {
      updatePlayhead._lastSec = sec;
      setNow(playheadNs);
    }
    // Allow buffered candle updates (e.g., higher TF) to become visible only once complete.
    for (const ch of charts?.values?.() ?? []) {
      flushPendingCandles(ch);
    }
    // Reveal any breaking-news headlines whose wire time we've now reached.
    try { revealNews(playheadNs); } catch {}
    try { drillOnPlayhead(playheadNs); } catch {}
  }
}

// ---------------- Breaking News (replayed catalysts) ----------------
let newsItems = [];        // full day's items for current symbol/day (ascending ts)
let newsRevealIdx = 0;     // count already revealed (ts <= playhead)
let newsLoadToken = 0;     // guards against out-of-order async loads

function initNewsWindow(){
  const list = $('newsList');
  if (!list) return;
  // Expand/collapse an item's body on click.
  list.addEventListener('click', (e)=>{
    if (e.target && e.target.closest('a')) return; // let links work
    const item = e.target.closest('.newsItem');
    if (item) item.classList.toggle('open');
  });
}

function _newsEmpty(msg){ return `<div class="newsEmpty">${msg}</div>`; }

function _escHtml(s){
  return String(s ?? '').replace(/[&<>"']/g, c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

/** Returns the URL only if it is http(s); otherwise null. Blocks javascript:/data: schemes. */
function _safeHttpUrl(u){
  const raw = String(u ?? '').trim();
  if (!raw) return null;
  try {
    const parsed = new URL(raw, window.location.origin);
    return (parsed.protocol === 'http:' || parsed.protocol === 'https:') ? parsed.href : null;
  } catch { return null; }
}

async function loadNews(){
  const sym = String($('symbol')?.value ?? '').trim();
  const day = String($('day')?.value ?? '').trim();
  const list = $('newsList');
  const count = $('newsCount');
  newsItems = [];
  newsRevealIdx = 0;
  const token = ++newsLoadToken;
  if (count) count.textContent = '';
  if (list) list.innerHTML = _newsEmpty('Loading news…');
  if (!sym || !day) { if (list) list.innerHTML = _newsEmpty('Set a symbol and day to load news.'); return; }
  try {
    const resp = await fetch(`/api/news?symbol=${encodeURIComponent(sym)}&day=${encodeURIComponent(day)}`);
    const data = await resp.json();
    if (token !== newsLoadToken) return; // a newer load superseded this one
    if (!resp.ok) { if (list) list.innerHTML = _newsEmpty('News error: ' + _escHtml(data?.detail ?? 'failed')); return; }
    newsItems = Array.isArray(data?.items) ? data.items : [];
    newsRevealIdx = 0;
    if (data?.blind) {
      if (list) list.innerHTML = _newsEmpty('News is hidden during blind sessions (headlines name the company).');
    } else if (!newsItems.length) {
      if (list) list.innerHTML = _newsEmpty(`No news on file for ${_escHtml(sym)} (${_escHtml(day)}).<br>Run <code>Data/download_news.py</code> to add headlines.`);
    } else {
      if (list) list.innerHTML = '';
      if (count) count.textContent = `0 / ${newsItems.length}`;
    }
    // Reveal anything already behind the current anchor (mid-session load / popout).
    revealNews(playheadNs ?? loadedStartNs);
  } catch (e) {
    if (token !== newsLoadToken) return;
    if (list) list.innerHTML = _newsEmpty('News error: ' + _escHtml(e?.message ?? e));
  }
}

function _renderNewsItem(it, fresh){
  const t = nsToEtHms(Number(it.ts_ns));
  // Escaping alone does not stop scheme abuse: a `javascript:` URL from the third-party news feed
  // would render as a clickable link. Only http(s) is allowed through.
  const safeUrl = _safeHttpUrl(it.url);
  const link = safeUrl ? ` · <a href="${_escHtml(safeUrl)}" target="_blank" rel="noopener noreferrer">open</a>` : '';
  const meta = `${_escHtml(it.source || '')}${link}`;
  const body = it.body
    ? `<div class="newsBody">${_escHtml(it.body)}${safeUrl ? `<br><a href="${_escHtml(safeUrl)}" target="_blank" rel="noopener noreferrer">${_escHtml(safeUrl)}</a>` : ''}</div>`
    : '';
  const div = document.createElement('div');
  div.className = 'newsItem' + (fresh ? ' fresh' : '');
  div.innerHTML = `
    <div class="newsItemHead">
      <span class="newsTime">${t}</span>
      <span class="newsHeadline">${_escHtml(it.headline)}</span>
    </div>
    <div class="newsMeta">${meta}</div>
    ${body}
  `;
  return div;
}

function revealNews(ns){
  if (ns == null || !newsItems.length) return;
  const list = $('newsList');
  const count = $('newsCount');
  if (!list) return;
  const fresh = newsRevealIdx > 0; // don't "flash" the backlog revealed at load time
  let changed = false;
  while (newsRevealIdx < newsItems.length && Number(newsItems[newsRevealIdx].ts_ns) <= Number(ns)) {
    const node = _renderNewsItem(newsItems[newsRevealIdx], fresh);
    list.insertBefore(node, list.firstChild); // newest on top
    newsRevealIdx++;
    changed = true;
  }
  if (changed && count) count.textContent = `${newsRevealIdx} / ${newsItems.length}`;
}

/** Re-render the revealed headline list so it contains exactly the items published at or before ns. */
function resetNewsToTime(ns){
  const list = $('newsList');
  const count = $('newsCount');
  if (!list) return;
  list.innerHTML = '';
  newsRevealIdx = 0;
  if (ns == null || !newsItems.length) {
    if (count) count.textContent = newsItems.length ? `0 / ${newsItems.length}` : '';
    return;
  }
  revealNews(ns);
  if (count) count.textContent = `${newsRevealIdx} / ${newsItems.length}`;
}

function resetTapeMonotonic(tsNs){
  lastTapeTsSeen = tsNs == null ? null : Number(tsNs);
}

let _lastErrToast = { msg: '', at: 0 };
function setErr(msg){
  const el = $('err');
  const m = String(msg || '');
  if (el) { el.textContent = m; el.title = m ? `${m}\n(click to dismiss)` : ''; }
  // Repeats of the same error (e.g. a hotkey held down) get one toast, not a stack.
  if (m && (m !== _lastErrToast.msg || Date.now() - _lastErrToast.at > 3000)) {
    _lastErrToast = { msg: m, at: Date.now() };
    showToast(m, { kind: 'error', ttl: 6000 });
  }
}
function setStatus(msg){
  const el = $('status');
  if (el) { el.textContent = msg || ''; el.title = msg || ''; }
}
/** Renders the replay clock from a playhead in ns (null clears it). */
function setNow(ns){
  const el = $('now');
  if (!el) return;
  if (ns == null || !Number.isFinite(Number(ns))) { el.innerHTML = ''; return; }
  const s = nsToEt(Number(ns));
  el.innerHTML = `<span class="clockT">${_escHtml(s.slice(11))}</span><span class="clockD">${_escHtml(s.slice(0, 10))} ET</span>`;
  try { _syncTimeline(Number(ns)); } catch {}
}

// ---------------- Toasts ----------------
const _toastByKey = new Map();
/**
 * Shows a transient notification. Toasts sharing a `key` update in place (one per order as its
 * partial fills arrive) instead of stacking up.
 */
function showToast(text, { kind = 'info', sub = '', ttl = 4000, key = null } = {}){
  const host = $('toasts');
  if (!host) return null;
  let el = key ? _toastByKey.get(key) : null;
  if (!el || !el.isConnected) {
    el = document.createElement('div');
    el.setAttribute('role', kind === 'error' ? 'alert' : 'status');
    el.addEventListener('click', ()=>{ el.remove(); if (key) _toastByKey.delete(key); });
    host.appendChild(el);
    if (key) _toastByKey.set(key, el);
    while (host.childElementCount > 6) host.firstElementChild?.remove();
  }
  el.className = `toast ${kind}`;
  el.innerHTML = `<div>${_escHtml(text)}</div>${sub ? `<div class="toastSub">${_escHtml(sub)}</div>` : ''}`;
  clearTimeout(el._t);
  el._t = setTimeout(()=>{ el.remove(); if (key) _toastByKey.delete(key); }, ttl);
  return el;
}

let _audioCtx = null;
/** Short tone on fills: higher for buys, lower for sells. */
function _fillBeep(side){
  try {
    if (!simSettings) simSettings = loadSimSettings();
    if (!simSettings.fillSound) return;
    _audioCtx = _audioCtx || new (window.AudioContext || window.webkitAudioContext)();
    const o = _audioCtx.createOscillator();
    const g = _audioCtx.createGain();
    o.frequency.value = (side === 'SELL') ? 520 : 880;
    g.gain.setValueAtTime(0.08, _audioCtx.currentTime);
    g.gain.exponentialRampToValueAtTime(0.0001, _audioCtx.currentTime + 0.15);
    o.connect(g).connect(_audioCtx.destination);
    o.start();
    o.stop(_audioCtx.currentTime + 0.16);
  } catch {}
}

/** Toast (and optional beep) for a fill, coalesced per order so partials update one toast. */
function _notifyFill(order, fill){
  const side = String(order.side || '').toUpperCase();
  const done = Number(order.filledQty || 0);
  const tot = Number(order.qty || 0);
  const oFills = fills.filter(f=> f.orderId === order.id);
  const q = oFills.reduce((a,f)=> a + Number(f.qty || 0), 0);
  const avg = q ? oFills.reduce((a,f)=> a + Number(f.qty) * Number(f.price), 0) / q : Number(fill.price);
  const full = done >= tot;
  const msg = `${full ? 'Filled' : 'Partial'} ${side} ${full ? tot : `${done}/${tot}`} ${order.symbol} @ ${avg.toFixed(4)}`;
  setStatus(msg);
  showToast(
    msg,
    { kind: side === 'SELL' ? 'sell' : 'buy', key: `fill-${order.id}`, sub: `${order.id} · ${_effectiveType(order)}`, ttl: full ? 4000 : 6000 },
  );
  _fillBeep(side);
}

// Hard-fail visibility: surface any JS errors into the UI instead of failing silently.
window.addEventListener('error', (ev)=>{
  try {
    const msg = `JS error: ${ev?.message ?? ev}`;
    console.error(msg, ev);
    setErr(msg);
  } catch {}
});
window.addEventListener('unhandledrejection', (ev)=>{
  try {
    const msg = `JS promise error: ${ev?.reason?.message ?? ev?.reason ?? ev}`;
    console.error(msg, ev);
    setErr(msg);
  } catch {}
});

const ET = 'America/New_York';
// Perf: reuse Intl formatters (creating them and using formatToParts per tick is expensive).
const _ET_DTF_FULL = new Intl.DateTimeFormat('en-CA', {
  timeZone: ET,
  year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit',
  hour12: false
});
const _ET_DTF_HMS = new Intl.DateTimeFormat('en-US', {
  timeZone: ET,
  hour: '2-digit', minute: '2-digit', second: '2-digit',
  hour12: false
});
function nsToEt(ns){
  const ms = Math.floor(ns / 1e6);
  const d = new Date(ms);
  // en-CA gives YYYY-MM-DD ordering; format() is much cheaper than formatToParts().
  // Some runtimes include a comma between date and time; normalize to a single space.
  return String(_ET_DTF_FULL.format(d)).replace(', ', ' ');
}
function nsToEtHms(ns){
  const ms = Math.floor(ns / 1e6);
  const d = new Date(ms);
  return String(_ET_DTF_HMS.format(d));
}

function fmtPx(p){
  if (p === null || p === undefined) return '';
  return Number(p).toFixed(4);
}

function _roundTo(x, decimals){
  const d = Math.max(0, Math.floor(Number(decimals || 0)));
  const f = Math.pow(10, d);
  const v = Number(x);
  if (!Number.isFinite(v)) return v;
  // Scale BEFORE nudging: Number.EPSILON is the spacing of doubles near 1.0, which is far smaller
  // than the representation error of a scaled price, so adding it to `v` directly was a no-op.
  return Math.round(v * f * (1 + Number.EPSILON)) / f;
}
// Round to the venue's minimum price increment: cents at/above $1, 1/100c below it. This must match
// _tickFor, or sub-dollar limits get rounded to a price that can never trade.
function _roundLmtPx(px){
  const p = Number(px);
  if (!Number.isFinite(p)) return null;
  const dec = (p < 1) ? 4 : 2;
  return { px: _roundTo(p, dec), dec };
}
function _applyLmtRoundingEl(el){
  if (!el) return;
  const raw = String(el.value || '').trim();
  if (!raw) return;
  const r = _roundLmtPx(raw);
  if (!r) return;
  try { el.step = (r.dec === 3) ? '0.001' : '0.01'; } catch {}
  el.value = Number(r.px).toFixed(r.dec);
}

// ---------------- LVL2 appearance settings ----------------
const L2_TIER_COLORS_KEY = 'sim-l2-tier-colors-v1';
const L2_DEFAULT_TIER_COLORS = ['#ffd400', '#ffffff', '#31ff69', '#ff3b3b'];
let l2TierColors = null;
let _l2Dom = null; // cached DOM refs for incremental LVL2 updates
let _l2TierBgCache = null; // array[10] -> {bidBg, askBg}

function _isHexColor(s){
  return (typeof s === 'string') && /^#[0-9a-fA-F]{6}$/.test(s.trim());
}

function loadL2TierColors(){
  try {
    const raw = localStorage.getItem(L2_TIER_COLORS_KEY);
    if (!raw) return [...L2_DEFAULT_TIER_COLORS];
    const v = JSON.parse(raw);
    if (!Array.isArray(v)) return [...L2_DEFAULT_TIER_COLORS];
    const out = v.map(x=>String(x).trim()).filter(_isHexColor);
    return (out.length > 0) ? out : [...L2_DEFAULT_TIER_COLORS];
  } catch {
    return [...L2_DEFAULT_TIER_COLORS];
  }
}

function saveL2TierColors(){
  try { localStorage.setItem(L2_TIER_COLORS_KEY, JSON.stringify(l2TierColors || [])); } catch {}
}

function initL2Window(){
  l2TierColors = loadL2TierColors();
  const gear = $('l2Gear');
  const panel = $('l2Panel');
  const list = $('l2ColorsList');
  if (!gear || !panel || !list) return;

  // Build LVL2 rows once and reuse DOM nodes (avoid innerHTML rebuild per tick).
  (function ensureL2Dom(){
    const tb = $('l2body');
    if (!tb) return;
    if (_l2Dom && _l2Dom.tb === tb && _l2Dom.rows && _l2Dom.rows.length === 10) return;
    tb.innerHTML = '';
    const rows = [];
    for (let i=0; i<10; i++){
      const tr = document.createElement('tr');
      tr.className = 'l2row';
      const bidPx = document.createElement('td'); bidPx.className = 'px bidx';
      const bidSz = document.createElement('td'); bidSz.className = 'sz bidx';
      const askPx = document.createElement('td'); askPx.className = 'px askx';
      const askSz = document.createElement('td'); askSz.className = 'sz askx';
      // keep the bold style, but do it once
      bidPx.style.color = '#000'; bidPx.style.fontWeight = '1000';
      bidSz.style.color = '#000'; bidSz.style.fontWeight = '1000';
      askPx.style.color = '#000'; askPx.style.fontWeight = '1000';
      askSz.style.color = '#000'; askSz.style.fontWeight = '1000';
      tr.appendChild(bidPx); tr.appendChild(bidSz); tr.appendChild(askPx); tr.appendChild(askSz);
      tb.appendChild(tr);
      rows.push({tr, bidPx, bidSz, askPx, askSz});
    }
    _l2Dom = { tb, rows, meta: $('l2meta') };
  })();

  function _recomputeL2TierBgs(){
    const colors = (Array.isArray(l2TierColors) && l2TierColors.length) ? l2TierColors : L2_DEFAULT_TIER_COLORS;
    const bg = (hex, a)=> {
      const r=parseInt(hex.slice(1,3),16), g=parseInt(hex.slice(3,5),16), b=parseInt(hex.slice(5,7),16);
      return `rgba(${r},${g},${b},${a})`;
    };
    _l2TierBgCache = [];
    for (let i=0; i<10; i++){
      const tier = colors[i % colors.length];
      const c = bg(tier, 0.92);
      _l2TierBgCache.push({bidBg: c, askBg: c});
    }
  }
  _recomputeL2TierBgs();

  function openPanel(){ panel.style.display = 'block'; }
  function closePanel(){ panel.style.display = 'none'; }
  gear.addEventListener('click', (e)=>{ e.preventDefault(); (panel.style.display === 'block') ? closePanel() : openPanel(); });
  $('l2ColorClose')?.addEventListener('click', (e)=>{ e.preventDefault(); closePanel(); });

  function rerenderColors(){
    if (!list) return;
    list.innerHTML = '';
    const colors = (Array.isArray(l2TierColors) && l2TierColors.length) ? l2TierColors : [...L2_DEFAULT_TIER_COLORS];
    colors.forEach((hex, idx)=>{
      const row = document.createElement('div');
      row.className = 'l2ColorRow';
      row.innerHTML = `
        <div class="l2ColorIdx">${idx+1}</div>
        <input type="color" value="${hex}">
        <button class="wbtn" data-act="up" title="Move up">↑</button>
        <button class="wbtn" data-act="dn" title="Move down">↓</button>
        <button class="wbtn" data-act="rm" title="Remove">✕</button>
      `;
      const inp = row.querySelector('input[type="color"]');
      inp?.addEventListener('input', ()=>{
        const v = String(inp.value || '').trim();
        if (_isHexColor(v)) {
          l2TierColors[idx] = v;
          saveL2TierColors();
          _recomputeL2TierBgs();
          try { if (currentBook) renderL2(currentBook); } catch {}
        }
      });
      row.querySelector('[data-act="up"]')?.addEventListener('click', (e)=>{
        e.preventDefault();
        if (idx <= 0) return;
        const tmp = l2TierColors[idx-1]; l2TierColors[idx-1] = l2TierColors[idx]; l2TierColors[idx] = tmp;
        saveL2TierColors(); rerenderColors();
        _recomputeL2TierBgs();
        try { if (currentBook) renderL2(currentBook); } catch {}
      });
      row.querySelector('[data-act="dn"]')?.addEventListener('click', (e)=>{
        e.preventDefault();
        if (idx >= l2TierColors.length-1) return;
        const tmp = l2TierColors[idx+1]; l2TierColors[idx+1] = l2TierColors[idx]; l2TierColors[idx] = tmp;
        saveL2TierColors(); rerenderColors();
        _recomputeL2TierBgs();
        try { if (currentBook) renderL2(currentBook); } catch {}
      });
      row.querySelector('[data-act="rm"]')?.addEventListener('click', (e)=>{
        e.preventDefault();
        if (l2TierColors.length <= 1) return;
        l2TierColors.splice(idx, 1);
        saveL2TierColors(); rerenderColors();
        _recomputeL2TierBgs();
        try { if (currentBook) renderL2(currentBook); } catch {}
      });
      list.appendChild(row);
    });
  }

  $('l2ColorAdd')?.addEventListener('click', (e)=>{
    e.preventDefault();
    l2TierColors = (Array.isArray(l2TierColors) ? l2TierColors : [...L2_DEFAULT_TIER_COLORS]);
    l2TierColors.push('#ffffff');
    saveL2TierColors();
    rerenderColors();
  });
  $('l2ColorReset')?.addEventListener('click', (e)=>{
    e.preventDefault();
    l2TierColors = [...L2_DEFAULT_TIER_COLORS];
    saveL2TierColors();
    _recomputeL2TierBgs();
    rerenderColors();
    try { if (currentBook) renderL2(currentBook); } catch {}
  });

  // Close if user clicks outside the panel (within the LVL2 window body).
  const l2win = $('l2');
  l2win?.addEventListener('mousedown', (ev)=>{
    if (!panel || panel.style.display !== 'block') return;
    const t = ev.target;
    if (t && (panel.contains(t) || gear.contains(t))) return;
    closePanel();
  });

  rerenderColors();
}

function renderL2(book){
  const bids = book?.bids || [];
  const asks = book?.asks || [];
  if (!_l2Dom || !_l2Dom.rows || _l2Dom.rows.length !== 10) {
    try { initL2Window(); } catch {}
  }
  if (!_l2Dom || !_l2Dom.rows) return;
  const bgs = Array.isArray(_l2TierBgCache) && _l2TierBgCache.length === 10 ? _l2TierBgCache : null;
  for (let i=0; i<10; i++){
    const b = bids[i] || [null, null];
    const a = asks[i] || [null, null];
    const row = _l2Dom.rows[i];
    row.bidPx.textContent = fmtPx(b[0]);
    row.bidSz.textContent = (b[1] == null) ? '' : String(b[1]);
    row.askPx.textContent = fmtPx(a[0]);
    row.askSz.textContent = (a[1] == null) ? '' : String(a[1]);
    if (bgs) {
      row.bidPx.style.background = bgs[i].bidBg;
      row.bidSz.style.background = bgs[i].bidBg;
      row.askPx.style.background = bgs[i].askBg;
      row.askSz.style.background = bgs[i].askBg;
    }
  }
  const bb = bids[0]?.[0], aa = asks[0]?.[0];
  const spr = (bb!=null && aa!=null) ? (aa - bb) : null;
  // Use the authoritative playhead time for display to avoid flicker/backwards jumps.
  const shownTs = (playheadNs != null) ? playheadNs : (book.ts_event ?? null);
  const meta = _l2Dom.meta || $('l2meta');
  if (meta) meta.textContent = `ts_event=${shownTs ? nsToEt(shownTs) : ''} ET   bid=${fmtPx(bb)}   ask=${fmtPx(aa)}   spread=${spr!=null ? spr.toFixed(4) : ''}`;
}

function classifyTrade(price){
  const bid = currentBook.bids?.[0]?.[0];
  const ask = currentBook.asks?.[0]?.[0];
  if (ask != null && price >= ask) return 'ask';
  if (bid != null && price <= bid) return 'bid';
  return 'mid';
}

const TAPE_MIN_KEY = 'sim-tape-min-size-v1';
let tapeMinSize = (()=>{ try { return Math.max(0, Number(localStorage.getItem(TAPE_MIN_KEY)) || 0); } catch { return 0; } })();

function appendTape(tr){
  const tape = $('tapeList');
  if (!tape) return;
  if (tapeMinSize > 0 && Number(tr?.size) < tapeMinSize) return;
  const line = document.createElement('div');
  const cls = classifyTrade(tr.price);
  line.className = 'tline ' + (cls === 'ask' ? 't-ask' : cls === 'bid' ? 't-bid' : 't-mid');
  line.dataset.size = String(tr.size);
  line.innerHTML = `
    <div class="ts">${nsToEtHms(tr.ts_event)}</div>
    <div>${fmtPx(tr.price)}</div>
    <div>${tr.size}</div>
  `;
  tape.prepend(line);
  while (tape.childNodes.length > 250) tape.removeChild(tape.lastChild);
}

function appendTapeBatch(trades){
  const tape = $('tapeList');
  if (!tape) return;
  if (!Array.isArray(trades) || trades.length === 0) return;
  // Render newest at top (prepend). Building a fragment avoids repeated layout thrash.
  const frag = document.createDocumentFragment();
  for (let i=0; i<trades.length; i++){
    const tr = trades[i];
    if (!tr) continue;
    if (tapeMinSize > 0 && Number(tr.size) < tapeMinSize) continue;
    const line = document.createElement('div');
    const cls = classifyTrade(tr.price);
    line.className = 'tline ' + (cls === 'ask' ? 't-ask' : cls === 'bid' ? 't-bid' : 't-mid');
    line.dataset.size = String(tr.size);
    line.innerHTML = `
      <div class="ts">${nsToEtHms(tr.ts_event)}</div>
      <div>${fmtPx(tr.price)}</div>
      <div>${tr.size}</div>
    `;
    frag.appendChild(line);
  }
  tape.insertBefore(frag, tape.firstChild);
  while (tape.childNodes.length > 250) tape.removeChild(tape.lastChild);
}

const TF_NS = {
  '1s': 1e9,
  '10s': 10e9,
  '1m': 60e9,
  '5m': 300e9,
};

function tfNs(tf){
  return TF_NS[tf] || 1e9;
}

// ---------------- TradingView Lightweight Charts ----------------
function _tvSecFromNs(ns){
  const v = Number(ns);
  if (!Number.isFinite(v)) return 0;
  return Math.floor(v / 1e9);
}

/**
 * The bars a chart may render, in time order.
 *
 * Every series on a chart (candles, volume, EMA/SMA/VWAP) must be built from THIS list. They share
 * one time scale, so any series carrying a timestamp the candlestick series lacks forces a
 * whitespace point into the candlestick series, and Lightweight Charts then throws "Value is null"
 * from its paint pass when the bar colorer dereferences that hole. Filtering each series on its own
 * notion of validity is what let them drift apart.
 */
function _tvRenderableBars(chart){
  return (chart?.candles || []).filter(c => _tvCandleFromInternal(c) != null);
}

/** A finite number, rejecting the values Number() would silently coerce to 0 (null, '', false). */
function _tvNum(v){
  if (v == null || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

function _tvCandleFromInternal(c){
  // Lightweight Charts expects {time: unixSeconds, open, high, low, close}
  if (!c) return null;
  const time = _tvSecFromNs(c.t);
  // Coercing with Number() alone turned a null price into 0, so a bar with a missing close was
  // drawn as a candle collapsing to $0.00 instead of being skipped.
  const open = _tvNum(c.o), high = _tvNum(c.h), low = _tvNum(c.l), close = _tvNum(c.c);
  if (!Number.isFinite(time) || open == null || high == null || low == null || close == null) return null;
  return { time, open, high, low, close };
}

/**
 * Volume point for a bar, or null if the bar is not renderable as a candle.
 *
 * The null check here must stay exactly as strict as _tvCandleFromInternal's. Series on one chart
 * share a time scale, so a timestamp present in the volume series but missing from the candlestick
 * series makes Lightweight Charts insert a *whitespace* point into the candlestick series. Its bar
 * colorer then does ensureNotNull() on that hole and throws "Value is null" from inside the paint
 * pass -- with no frame of our code on the stack, and far away from the setData call that caused
 * it. Deriving both points from the same validity test is what keeps the two series aligned.
 */
function _tvVolFromInternal(c){
  if (!_tvCandleFromInternal(c)) return null;
  const up = Number(c.c) >= Number(c.o);
  const time = _tvSecFromNs(c.t);
  const vv = Number(c.v ?? 0);
  return {
    time,
    value: Number.isFinite(vv) ? vv : 0,
    color: up ? 'rgba(37,211,102,0.55)' : 'rgba(255,77,77,0.55)',
  };
}

function tvInit(chart){
  if (!window.LightweightCharts) {
    const msg = 'TradingView Lightweight Charts failed to load (no LightweightCharts global).';
    console.error(msg);
    setErr(msg);
    return;
  }
  if (!chart?.container) return;

  function _tvCrosshairModeNormal(){
    // Backwards/forwards compatible: some builds expose CrosshairMode enum, others don't.
    try { return LightweightCharts?.CrosshairMode?.Normal; } catch {}
    return undefined;
  }

  function _etTimeLabelFromSec(sec, tf){
    // Render timestamps in America/New_York (ET) so 09:30 ET shows as 09:30 (not 14:30 UTC).
    // Lightweight Charts provides UTC seconds; we format in ET.
    const ms = Number(sec) * 1000;
    if (!Number.isFinite(ms)) return '';
    const d = new Date(ms);
    const showSeconds = (tf === '1s' || tf === '10s');
    const opts = showSeconds
      ? { timeZone: ET, hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false }
      : { timeZone: ET, hour: '2-digit', minute: '2-digit', hour12: false };
    try {
      return new Intl.DateTimeFormat('en-US', opts).format(d);
    } catch {
      // Fallback: use existing ns->ET formatter
      const ns = Number(sec) * 1e9;
      return showSeconds ? nsToEt(ns).slice(11,19) : nsToEt(ns).slice(11,16);
    }
  }

  function _tvTimeFormatter(time){
    // time can be a number (unix seconds) or a business day object in some cases.
    if (typeof time === 'number') return _etTimeLabelFromSec(time, chart.tf);
    if (time && typeof time === 'object' && time.year && time.month && time.day) {
      // Treat business day as midnight UTC and format in ET.
      const d = new Date(Date.UTC(time.year, time.month - 1, time.day, 0, 0, 0));
      const sec = Math.floor(d.getTime() / 1000);
      return _etTimeLabelFromSec(sec, chart.tf);
    }
    return String(time ?? '');
  }

  function _tvTickMarkFormatter(time /*, tickMarkType, locale */){
    // Tick labels (x-axis) use tickMarkFormatter, not timeFormatter, in Lightweight Charts.
    return _tvTimeFormatter(time);
  }

  function _tvAddCandles(api, options){
    // v3/v4: api.addCandlestickSeries
    if (api && typeof api.addCandlestickSeries === 'function') return api.addCandlestickSeries(options);
    // v5+: api.addSeries(CandlestickSeries, options) or api.addSeries('Candlestick', options)
    if (api && typeof api.addSeries === 'function') {
      const C = LightweightCharts?.CandlestickSeries;
      if (C) return api.addSeries(C, options);
      // Some docs mention string-based type.
      try { return api.addSeries('Candlestick', options); } catch {}
      try { return api.addSeries('CandlestickSeries', options); } catch {}
    }
    throw new Error('No candlestick series API found (addCandlestickSeries/addSeries unavailable).');
  }

  function _tvAddHistogram(api, options){
    if (api && typeof api.addHistogramSeries === 'function') return api.addHistogramSeries(options);
    if (api && typeof api.addSeries === 'function') {
      const H = LightweightCharts?.HistogramSeries;
      if (H) return api.addSeries(H, options);
      try { return api.addSeries('Histogram', options); } catch {}
      try { return api.addSeries('HistogramSeries', options); } catch {}
    }
    throw new Error('No histogram series API found (addHistogramSeries/addSeries unavailable).');
  }

  try {
    // Create chart
    chart.tv = LightweightCharts.createChart(chart.container, {
      layout: { background: { color: '#0b1220' }, textColor: 'rgba(230,237,243,0.9)' },
      grid: { vertLines: { color: 'rgba(34,48,69,0.55)' }, horzLines: { color: 'rgba(34,48,69,0.55)' } },
      rightPriceScale: {
        borderColor: 'rgba(34,48,69,0.8)',
        // Reduce wasted headroom while keeping space for the volume band at the bottom.
        scaleMargins: { top: 0.05, bottom: 0.22 },
      },
      timeScale: {
        borderColor: 'rgba(34,48,69,0.8)',
        timeVisible: true,
        secondsVisible: (chart.tf === '1s' || chart.tf === '10s'),
        tickMarkFormatter: _tvTickMarkFormatter,
      },
      crosshair: (_tvCrosshairModeNormal() != null) ? { mode: _tvCrosshairModeNormal() } : undefined,
      localization: { timeFormatter: _tvTimeFormatter },
    });
    // Some versions use applyOptions for localization; do both, safely.
    try { chart.tv.applyOptions({
      localization: { timeFormatter: _tvTimeFormatter },
      timeScale: { tickMarkFormatter: _tvTickMarkFormatter, secondsVisible: (chart.tf === '1s' || chart.tf === '10s') },
      rightPriceScale: { scaleMargins: { top: 0.05, bottom: 0.22 } },
    }); } catch {}
  } catch (e) {
    const msg = `LightweightCharts.createChart failed: ${e?.message ?? e}`;
    console.error(msg, e);
    setErr(msg);
    return;
  }

  try {
    chart.candleSeries = _tvAddCandles(chart.tv, {
      upColor: 'rgba(37,211,102,0.9)',
      downColor: 'rgba(255,77,77,0.9)',
      wickUpColor: 'rgba(37,211,102,0.9)',
      wickDownColor: 'rgba(255,77,77,0.9)',
      borderUpColor: 'rgba(37,211,102,0.9)',
      borderDownColor: 'rgba(255,77,77,0.9)',
    });
  } catch (e) {
    const msg = `addCandlestickSeries failed: ${e?.message ?? e}`;
    console.error(msg, e);
    setErr(msg);
    return;
  }

  try {
    chart.volSeries = _tvAddHistogram(chart.tv, {
      priceScaleId: '',
      priceFormat: { type: 'volume' },
      lastValueVisible: false,
    });
    // Put volume at the bottom
    chart.volSeries.priceScale().applyOptions({ scaleMargins: { top: 0.82, bottom: 0 } });
  } catch (e) {
    const msg = `addHistogramSeries failed: ${e?.message ?? e}`;
    console.error(msg, e);
    setErr(msg);
    // keep going without volume
    chart.volSeries = null;
  }

  // Crosshair -> OHLC HUD
  try {
    chart.tv.subscribeCrosshairMove((param)=>{
      if (!param || !param.time) { chart.ohlcEl.textContent = ''; return; }
      const data = param.seriesData?.get?.(chart.candleSeries);
      if (!data) { chart.ohlcEl.textContent = ''; return; }
      const vData = chart.volSeries ? (param.seriesData?.get?.(chart.volSeries) ?? null) : null;
      const vv = (vData && Number.isFinite(Number(vData.value))) ? Math.trunc(Number(vData.value)) : null;
      const sec = Number(param.time);
      const tNs = Number.isFinite(sec) ? (sec * 1e9) : null;
      if (tNs == null) { chart.ohlcEl.textContent = ''; return; }
      chart.ohlcEl.textContent =
        `${nsToEt(tNs)}  O ${fmtPx(data.open)}  H ${fmtPx(data.high)}  L ${fmtPx(data.low)}  C ${fmtPx(data.close)}  V ${vv ?? ''}`;
    });
  } catch {
    // non-fatal: the OHLC readout is cosmetic, the chart still works without it
  }

  // Load more history when the user scrolls near the start.
  chart.tv.timeScale().subscribeVisibleLogicalRangeChange((range)=>{
    if (!range) return;
    if (chart.loadingMore || !chart.canLoadMore) return;
    // When close to the left edge, fetch more candles.
    if (range.from < 50) loadMoreHistory(chart, 500);
  });

  tvResize(chart);
}

function tvResize(chart){
  // IMPORTANT: size the chart to its actual container, not the whole wrap.
  // When MACD pane is enabled, the wrap includes both panes; sizing the main chart to the wrap
  // causes the bottom (volume band) to be clipped because the main container is smaller.
  if (!chart?.tv || !chart?.container) return;
  const rect = chart.container.getBoundingClientRect();
  if (!rect || rect.width <= 2 || rect.height <= 2) return;
  chart.tv.applyOptions({ width: Math.floor(rect.width), height: Math.floor(rect.height) });
  // If MACD pane is enabled, resize it too.
  try { if (chart.macdTv && chart.macdContainer && chart.macdWrap && chart.macdWrap.style.display !== 'none') {
    const r2 = chart.macdContainer.getBoundingClientRect();
    chart.macdTv.applyOptions({ width: Math.floor(r2.width), height: Math.floor(r2.height) });
  }} catch {}
}

// ---------------- Bot run overlay ----------------
//
// Shows where rcbot entered and exited on this session, and -- more usefully -- where it
// found a setup and refused it. The labelled-candidate analysis says the detectors see a
// winning structure on 26 of 33 days while the gates keep 2, so the rejections are the
// interesting objects: a grey dot sitting at the bottom of a move you can see with your own
// eyes is a gate that needs explaining.
let botRun = null;          // run_id currently overlaid, or null
let botSession = null;      // { trades, fills, candidates } for the loaded symbol/day
let botShowFills = true;
let botShowRejects = false; // off by default: a session has ~30 of them and they crowd the chart
let botReviewItems = [];    // run-wide queue from /api/botreviews
let botReviewMode = 'trade';
let botReviewIndex = 0;
let botReviewDirty = false;
let botReviewSaving = false;
let botReviewCompleteFactors = true;

function _botReviewQueue(){
  return botReviewItems.filter(item => item.item_type === botReviewMode);
}

function _botReviewCurrent(){
  const queue = _botReviewQueue();
  if (!queue.length) return null;
  botReviewIndex = Math.max(0, Math.min(botReviewIndex, queue.length - 1));
  return queue[botReviewIndex];
}

function _botReviewSeekNs(item, phase='before'){
  if (!item) return null;
  const value = phase === 'after' ? item.after_ts_ns : item.before_ts_ns;
  const ns = Number(value);
  return Number.isFinite(ns) && ns > 0 ? ns : null;
}

function _botCandidateFactors(candidate){
  if (Array.isArray(candidate?.blocking_factors)) return candidate.blocking_factors;
  if (candidate?.outcome !== 'emitted' && Array.isArray(candidate?.failed_gates)){
    return candidate.failed_gates;
  }
  return [];
}

/**
 * Attaches markers to a series across Lightweight Charts versions.
 * v3/v4 expose series.setMarkers(); v5 moved it to a standalone createSeriesMarkers()
 * primitive that returns a handle you have to keep in order to update it later.
 */
function _applyMarkers(chart, series, markers){
  if (!series) return;
  try {
    if (typeof series.setMarkers === 'function') { series.setMarkers(markers); return; }
    const factory = window.LightweightCharts?.createSeriesMarkers;
    if (typeof factory !== 'function') return;
    if (chart._markerHandle && typeof chart._markerHandle.setMarkers === 'function') {
      chart._markerHandle.setMarkers(markers);
    } else {
      chart._markerHandle = factory(series, markers);
    }
  } catch (e) {
    console.warn('marker apply failed', e);
  }
}

/**
 * The bar a fill belongs to, as the time scale identifies it.
 *
 * Markers must carry a bar's OWN time, not the event's. Bars are keyed by bucket open
 * (`_candle_msg` sends `t` = bucket start), so a fill at 08:41:05 tagged with 08:41:05 matches
 * no bar on a 1m chart and Lightweight Charts snaps it forward to the next one -- every entry
 * and exit drew a full bar late, and up to five minutes late on the 5m chart. Flooring to the
 * chart's own timeframe is the same bucket arithmetic that produced the bars.
 *
 * Seconds, not nanoseconds: ns timestamps are ~1.8e18, far past Number.MAX_SAFE_INTEGER, so
 * bucketing in ns would be done on a rounded value. Unix seconds are ~1.8e9 and exact.
 */
function _botMarkerTime(chart, ns){
  const sec = _tvSecFromNs(ns);
  const tfSec = Math.max(1, Math.round(tfNs(chart?.tf) / 1e9));
  return Math.floor(sec / tfSec) * tfSec;
}

function _botMarkersFor(chart){
  const out = [];

  // The user's own fills, so a session can be reviewed on the chart it was traded from.
  // Distinct colors from the bot's markers (blue/amber vs green/red) keep the two legible together.
  if (typeof showMyTradeMarkers === 'undefined' || showMyTradeMarkers){
    const mine = (typeof fills !== 'undefined' && Array.isArray(fills)) ? fills : [];
    for (const f of mine){
      if (f?.ts_ns == null) continue;
      const buy = String(f.side).toUpperCase() === 'BUY';
      out.push({
        time: _botMarkerTime(chart, f.ts_ns),
        position: buy ? 'belowBar' : 'aboveBar',
        color: buy ? '#2962ff' : '#ffb300',
        shape: buy ? 'arrowUp' : 'arrowDown',
        text: `ME ${buy ? 'BUY' : 'SELL'} ${f.qty} @ ${Number(f.price).toFixed(2)}`,
      });
    }
  }

  if (!botSession) { out.sort((a, b) => a.time - b.time); return out; }

  if (botShowFills){
    for (const f of (botSession.fills || [])){
      const buy = String(f.side).toUpperCase() === 'BUY';
      const tag = String(f.tag || '');
      out.push({
        time: _botMarkerTime(chart, f.ts_ns),
        position: buy ? 'belowBar' : 'aboveBar',
        color: buy ? '#26a69a' : (tag === 'bailout' ? '#ff9f43' : '#ef5350'),
        shape: buy ? 'arrowUp' : 'arrowDown',
        text: `${buy ? 'BUY' : 'SELL'} ${f.qty} @ ${Number(f.price).toFixed(2)}${tag ? ' ' + tag : ''}`,
      });
    }
  }

  if (botShowRejects){
    for (const c of (botSession.candidates || [])){
      if (c.outcome === 'emitted') continue;
      const gates = (c.failed_gates || []).join(', ');
      out.push({
        time: _botMarkerTime(chart, c.ts_ns),
        position: 'belowBar',
        color: 'rgba(140,150,165,0.85)',
        shape: 'circle',
        text: gates ? `x ${gates}` : 'x rejected',
      });
    }
  }

  // Lightweight Charts requires markers in ascending time order and silently misbehaves
  // otherwise. Fills and candidates are each sorted but interleave.
  out.sort((a, b) => a.time - b.time);
  return out;
}

function refreshBotMarkers(){
  for (const chart of charts.values()){
    _applyMarkers(chart, chart.candleSeries, _botMarkersFor(chart));
  }
}

async function loadBotSession(){
  const sym = $('symbol')?.value?.trim?.().toUpperCase() ?? '';
  const day = $('day')?.value?.trim?.() ?? '';
  if (!botRun || !sym || !day){
    botSession = null;
    refreshBotMarkers();
    renderBotWindow();
    return;
  }
  try {
    const resp = await fetch(
      `/api/botrun?run=${encodeURIComponent(botRun)}&symbol=${encodeURIComponent(sym)}&day=${encodeURIComponent(day)}`
    );
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    botSession = await resp.json();
  } catch (e) {
    console.warn('bot run load failed', e);
    botSession = null;
  }
  refreshBotMarkers();
  renderBotWindow();
}

async function loadBotReviewQueue(){
  botReviewItems = [];
  botReviewIndex = 0;
  botReviewDirty = false;
  botReviewCompleteFactors = true;
  if (!botRun){
    renderBotReviewPanel();
    return;
  }
  try {
    const resp = await fetch(`/api/botreviews?run=${encodeURIComponent(botRun)}`);
    const data = await resp.json().catch(()=>null);
    if (!resp.ok || !data) throw new Error(data?.detail || `HTTP ${resp.status}`);
    botReviewItems = Array.isArray(data.items) ? data.items : [];
    botReviewCompleteFactors = data.complete_blocking_factors !== false;
    if (!_botReviewQueue().length && botReviewItems.some(x => x.item_type === 'near_miss')){
      botReviewMode = 'near_miss';
    }
  } catch (e) {
    console.warn('bot review queue load failed', e);
    setStatus(`Bot review load failed: ${e?.message ?? e}`);
  }
  renderBotReviewPanel();
}

function renderBotReviewPanel(){
  const mode = $('bot-review-mode');
  const counter = $('bot-review-counter');
  const prev = $('bot-review-prev');
  const next = $('bot-review-next');
  const before = $('bot-review-before');
  const after = $('bot-review-after');
  const detail = $('bot-review-detail');
  const note = $('bot-review-note');
  const save = $('bot-review-save');
  const status = $('bot-review-status');
  if (!mode || !counter || !detail || !note) return;

  mode.value = botReviewMode;
  const queue = _botReviewQueue();
  const item = _botReviewCurrent();
  counter.textContent = item ? `${botReviewIndex + 1} of ${queue.length}` : `0 of ${queue.length}`;
  prev.disabled = !item || botReviewIndex <= 0 || botReviewSaving;
  next.disabled = !item || botReviewIndex >= queue.length - 1 || botReviewSaving;
  before.disabled = !item || botReviewSaving;
  after.disabled = !item || botReviewSaving;
  save.disabled = !item || !botReviewDirty || botReviewSaving;

  if (!item){
    detail.textContent = botRun
      ? (botReviewMode === 'trade' ? 'No taken trades in this run.' : 'No 1–2 factor near misses in this run.')
      : 'Pick a bot run to start reviewing.';
    if (!botReviewDirty) note.value = '';
    note.disabled = true;
    note.dataset.candidateId = '';
    if (status) status.textContent = '';
    return;
  }

  note.disabled = false;
  const factors = (item.blocking_factors || []).join(', ');
  const prices = [
    Number.isFinite(Number(item.trigger_px)) ? `entry ${Number(item.trigger_px).toFixed(2)}` : '',
    Number.isFinite(Number(item.stop_px)) ? `stop ${Number(item.stop_px).toFixed(2)}` : '',
    Number.isFinite(Number(item.target_px)) ? `target ${Number(item.target_px).toFixed(2)}` : '',
  ].filter(Boolean).join(' · ');
  const result = item.item_type === 'trade'
    ? `${_escHtml(item.reason || 'trade')} · ${Number(item.pnl || 0).toFixed(2)} P&amp;L`
      + (Number.isFinite(Number(item.realized_r)) ? ` · ${Number(item.realized_r).toFixed(2)}R` : '')
    : `blocked by ${_escHtml(factors)}`;
  const features = item.features || {};
  const context = [
    Number.isFinite(Number(features.flow_z)) ? `flow ${Number(features.flow_z).toFixed(2)}` : '',
    Number.isFinite(Number(features.spread)) ? `spread ${Number(features.spread).toFixed(2)}` : '',
    Number.isFinite(Number(features.trailing_1m_volume))
      ? `1m vol ${Math.trunc(Number(features.trailing_1m_volume)).toLocaleString()}` : '',
  ].filter(Boolean).join(' · ');
  detail.innerHTML =
    `<strong>${_escHtml(item.symbol)} ${_escHtml(item.day)}</strong> · `
    + `${_escHtml(item.detector || '')} ${_escHtml(item.grade || '')} · ${prices}`
    + `<br>${result}${context ? ` · ${_escHtml(context)}` : ''}`
    + (!botReviewCompleteFactors
      ? '<br><span style="color:var(--warn);">Older export: re-export for regime/risk near misses.</span>'
      : '');

  if (note.dataset.candidateId !== item.candidate_id || !botReviewDirty){
    note.value = item.review?.note || '';
    note.dataset.candidateId = item.candidate_id;
    botReviewDirty = false;
    save.disabled = true;
  }
  if (status && !botReviewSaving){
    status.textContent = item.review?.updated_at ? 'Saved' : 'Not reviewed';
  }
}

async function saveBotReview(){
  const item = _botReviewCurrent();
  const note = $('bot-review-note');
  const status = $('bot-review-status');
  if (!item || !note || !botReviewDirty) return true;
  botReviewSaving = true;
  if (status) status.textContent = 'Saving…';
  renderBotReviewPanel();
  try {
    const resp = await fetch('/api/botreviews', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        run: botRun,
        candidate_id: item.candidate_id,
        note: note.value,
      }),
    });
    const data = await resp.json().catch(()=>null);
    if (!resp.ok || !data) throw new Error(data?.detail || `HTTP ${resp.status}`);
    item.review = data.review;
    botReviewDirty = false;
    if (status) status.textContent = 'Saved';
    return true;
  } catch (e) {
    if (status) status.textContent = `Save failed: ${e?.message ?? e}`;
    return false;
  } finally {
    botReviewSaving = false;
    renderBotReviewPanel();
  }
}

async function openBotReviewItem(item, phase='before'){
  const ns = _botReviewSeekNs(item, phase);
  if (!item || ns == null) return;
  $('symbol').value = item.symbol;
  $('day').value = item.day;
  $('ts').value = nsToEt(ns);
  await doLoad(true);
}

async function navigateBotReview(delta){
  if (!(await saveBotReview())) return;
  const queue = _botReviewQueue();
  if (!queue.length) return;
  botReviewIndex = Math.max(0, Math.min(botReviewIndex + delta, queue.length - 1));
  botReviewDirty = false;
  renderBotReviewPanel();
  await openBotReviewItem(_botReviewCurrent(), 'before');
}

async function selectBotReviewCandidate(candidateId, open=true){
  const item = botReviewItems.find(x => x.candidate_id === candidateId);
  if (!item) return false;
  if (!(await saveBotReview())) return false;
  botReviewMode = item.item_type;
  botReviewIndex = _botReviewQueue().findIndex(x => x.candidate_id === candidateId);
  botReviewDirty = false;
  renderBotReviewPanel();
  if (open) await openBotReviewItem(item, 'before');
  return true;
}

function tvSetData(chart){
  if (!chart?.candleSeries) return;
  const candles = _tvRenderableBars(chart);
  const data = candles.map(_tvCandleFromInternal).filter(x=>x);
  const vols = candles.map(_tvVolFromInternal).filter(x=>x);
  const ts = chart.tv?.timeScale?.();
  const prevRange = ts?.getVisibleLogicalRange?.() || null;
  const prevFirstT = (chart._tvSeriesFirstT != null) ? Number(chart._tvSeriesFirstT) : null;
  try {
    console.debug(`[tv] setData ${chart.id} tf=${chart.tf} candles=${data.length} vols=${vols.length}`);
    chart.candleSeries.setData(data);
    if (chart.volSeries) chart.volSeries.setData(vols);
    // What the series now holds. tvUpdateLast() appends from _tvSeriesLastT forward, and the
    // prepend detection below compares against _tvSeriesFirstT.
    chart._tvSeriesFirstT = candles.length ? Number(candles[0].t) : null;
    chart._tvSeriesLastT = candles.length ? Number(candles[candles.length - 1].t) : null;
    // IMPORTANT: do NOT fitContent() on every setData. That "zooms out" the chart periodically
    // (especially on higher TF when completed candles are applied). Only auto-fit on initial load
    // or explicit snapshot reload.
    if (chart._fitNext) {
      chart._fitNext = false;
      try { ts?.fitContent?.(); } catch {}
    } else if (prevRange && ts?.setVisibleLogicalRange) {
      try {
        // If we prepended history, shift the logical range so the user stays on the same bars.
        // Count bars older than the previous first bar rather than comparing lengths: bars appended
        // live via update() also grow the length, and treating that growth as a prepend shoved the
        // view forward by that many bars on every later setData.
        let delta = 0;
        if (prevFirstT != null) {
          while (delta < candles.length && Number(candles[delta].t) < prevFirstT) delta++;
        }
        if (delta > 0) {
          ts.setVisibleLogicalRange({ from: prevRange.from + delta, to: prevRange.to + delta });
        } else {
          ts.setVisibleLogicalRange(prevRange);
        }
      } catch {}
    }
    if (chart.hudEl) chart.hudEl.textContent = `Bars: ${data.length}`;
    chart._indDirty = true;
    // setData drops existing markers, so any bot overlay has to be re-applied here rather
    // than only when the run is selected.
    if (botSession) _applyMarkers(chart, chart.candleSeries, _botMarkersFor(chart));
  } catch (e) {
    const msg = `Chart setData failed (tf=${chart.tf}): ${e?.message ?? e}`;
    console.error(msg, e);
    setErr(msg);
  }
}

/**
 * Pushes every bar the series has not seen yet, plus its current newest bar (which may have been
 * updated in place), via update().
 *
 * This used to push only the newest bar. That was fine while one redraw ran per new bar, but any
 * time two or more bars were appended between redraws -- a hidden tab, where rAF is frozen while the
 * stream keeps running, or a burst that opens several buckets in one frame -- every bar but the last
 * never reached the series. The chart then showed a hole where the EMA (rebuilt from chart.candles
 * with setData) ran straight through, and on refocus it looked like the chart had skipped ahead.
 */
function tvUpdateLast(chart){
  if (!chart?.candleSeries) return;
  const n = chart.candles?.length || 0;
  if (n === 0) return;
  const seriesLastT = (chart._tvSeriesLastT != null) ? Number(chart._tvSeriesLastT) : null;
  if (seriesLastT == null) {
    // The series has never been populated; update() cannot bootstrap it.
    tvSetData(chart);
    return;
  }
  // Walk back from the tail to the bar the series already has as its newest. update() rejects any
  // time older than that, so only this tail may be pushed.
  let i = n - 1;
  while (i >= 0 && Number(chart.candles[i].t) > seriesLastT) i--;
  const start = (i >= 0 && Number(chart.candles[i].t) === seriesLastT) ? i : i + 1;
  const last = chart.candles[n-1];
  try {
    for (let j = start; j < n; j++) {
      const bar = chart.candles[j];
      const c = _tvCandleFromInternal(bar);
      if (!c) continue;
      chart.candleSeries.update(c);
      const v = _tvVolFromInternal(bar);
      if (v && chart.volSeries) chart.volSeries.update(v);
      chart._tvSeriesLastT = Number(bar.t);
    }
  } catch (e) {
    const msg = `Chart update failed (tf=${chart.tf}): ${e?.message ?? e}`;
    console.error(msg, e);
    setErr(msg);
  }
  // HUD uses last candle (lightweight; avoids depending on crosshair)
  chart.hudEl.textContent = last ? `Last: ${fmtPx(last.c)} @ ${nsToEt(last.t).slice(11,19)} ET` : '';
  chart._indDirty = true;
}

function _emaSeries(values, period){
  const out = new Array(values.length).fill(null);
  const k = 2/(period+1);
  let prev = null;
  for (let i=0;i<values.length;i++){
    const v = values[i];
    if (!Number.isFinite(v)) { out[i] = prev; continue; }
    prev = (prev==null) ? v : (v*k + prev*(1-k));
    out[i] = prev;
  }
  return out;
}

function _computeSmaPoints(candles, period){
  const out = [];
  const win = [];
  let sum = 0;
  for (let i=0;i<candles.length;i++){
    const c = candles[i];
    const v = Number(c.c);
    win.push(v);
    if (Number.isFinite(v)) sum += v;
    if (win.length > period){
      const old = win.shift();
      if (Number.isFinite(old)) sum -= old;
    }
    if (win.length === period){
      const time = _tvSecFromNs(c.t);
      if (Number.isFinite(time)) out.push({ time, value: sum/period });
    }
  }
  return out;
}

function _computeEmaPoints(candles, period){
  const out = [];
  const p = Math.max(2, Math.floor(Number(period || 9)));
  const closes = candles.map(c=>Number(c.c));
  const em = _emaSeries(closes, p);
  for (let i=0;i<candles.length;i++){
    const time = _tvSecFromNs(candles[i].t);
    const v = em[i];
    if (!Number.isFinite(time) || !Number.isFinite(v)) continue;
    out.push({ time, value: v });
  }
  return out;
}

function _computeVwapPoints(candles, period){
  // VWAP using typical price * volume, either cumulative (period=0) or rolling N bars
  const out = [];
  let pv = 0, vv = 0;
  const q = []; // {pv, v}
  for (let i=0;i<candles.length;i++){
    const c = candles[i];
    const v = Number(c.v ?? 0);
    const tp = (Number(c.h) + Number(c.l) + Number(c.c)) / 3;
    const pv_i = (Number.isFinite(tp) && Number.isFinite(v)) ? (tp * v) : 0;
    const v_i = Number.isFinite(v) ? v : 0;
    if (period > 0) {
      q.push({pv: pv_i, v: v_i});
      pv += pv_i; vv += v_i;
      while (q.length > period){
        const x = q.shift();
        pv -= x.pv; vv -= x.v;
      }
    } else {
      pv += pv_i; vv += v_i;
    }
    const val = (vv > 0) ? (pv/vv) : null;
    if (val != null && Number.isFinite(val)) {
      const time = _tvSecFromNs(c.t);
      if (Number.isFinite(time)) out.push({ time, value: val });
    }
  }
  return out;
}

function _computeMacdPoints(candles, fast, slow, signal){
  const closes = candles.map(c=>Number(c.c));
  const eF = _emaSeries(closes, fast);
  const eS = _emaSeries(closes, slow);
  const mac = closes.map((_,i)=> (Number(eF[i]) - Number(eS[i])));
  const sig = _emaSeries(mac, signal);
  const hist = mac.map((v,i)=> (Number(v) - Number(sig[i])));
  const macPts = [], sigPts = [], histPts = [];
  for (let i=0;i<candles.length;i++){
    const time = _tvSecFromNs(candles[i].t);
    if (!Number.isFinite(time)) continue;
    const m = mac[i], s = sig[i], h = hist[i];
    if (Number.isFinite(m)) macPts.push({ time, value: m });
    if (Number.isFinite(s)) sigPts.push({ time, value: s });
    if (Number.isFinite(h)) histPts.push({ time, value: h, color: h>=0 ? 'rgba(37,211,102,0.55)' : 'rgba(255,77,77,0.55)' });
  }
  return { macPts, sigPts, histPts };
}

function tvEnsureIndicators(chart){
  if (!chart?.tv) return;
  const emaOn = !!chart.indEmaEl?.checked;
  const smaOn = !!chart.indSmaEl?.checked;
  const vwapOn = !!chart.indVwapEl?.checked;
  const macdOn = !!chart.indMacdEl?.checked;

  // EMA
  if (emaOn && !chart.emaSeries) {
    try {
      chart.emaSeries = (typeof chart.tv.addLineSeries === 'function')
        ? chart.tv.addLineSeries({ color: 'rgba(177,108,255,0.95)', lineWidth: 2 })
        : (typeof chart.tv.addSeries === 'function' && LightweightCharts?.LineSeries)
          ? chart.tv.addSeries(LightweightCharts.LineSeries, { color: 'rgba(177,108,255,0.95)', lineWidth: 2 })
          : null;
    } catch {}
  }
  if (!emaOn && chart.emaSeries) { try { chart.tv.removeSeries(chart.emaSeries); } catch {} chart.emaSeries = null; }

  // SMA
  if (smaOn && !chart.smaSeries) {
    try {
      chart.smaSeries = (typeof chart.tv.addLineSeries === 'function')
        ? chart.tv.addLineSeries({ color: 'rgba(255,212,0,0.95)', lineWidth: 2 })
        : (typeof chart.tv.addSeries === 'function' && LightweightCharts?.LineSeries)
          ? chart.tv.addSeries(LightweightCharts.LineSeries, { color: 'rgba(255,212,0,0.95)', lineWidth: 2 })
          : null;
    } catch {}
  }
  if (!smaOn && chart.smaSeries) { try { chart.tv.removeSeries(chart.smaSeries); } catch {} chart.smaSeries = null; }

  // VWAP
  if (vwapOn && !chart.vwapSeries) {
    try {
      chart.vwapSeries = (typeof chart.tv.addLineSeries === 'function')
        ? chart.tv.addLineSeries({ color: 'rgba(51,161,255,0.95)', lineWidth: 2 })
        : (typeof chart.tv.addSeries === 'function' && LightweightCharts?.LineSeries)
          ? chart.tv.addSeries(LightweightCharts.LineSeries, { color: 'rgba(51,161,255,0.95)', lineWidth: 2 })
          : null;
    } catch {}
  }
  if (!vwapOn && chart.vwapSeries) { try { chart.tv.removeSeries(chart.vwapSeries); } catch {} chart.vwapSeries = null; }

  // MACD pane
  if (macdOn) {
    chart.macdWrap.style.display = 'block';
    if (!chart.macdTv) {
      try {
        const _macdTimeFmt = (t)=> {
          if (typeof t === 'number') {
            const showSeconds = (chart.tf === '1s' || chart.tf === '10s');
            const opts = showSeconds
              ? { timeZone: ET, hour:'2-digit', minute:'2-digit', second:'2-digit', hour12:false }
              : { timeZone: ET, hour:'2-digit', minute:'2-digit', hour12:false };
            return new Intl.DateTimeFormat('en-US', opts).format(new Date(t*1000));
          }
          return String(t ?? '');
        };
        const _macdTickFmt = (t /*, tickMarkType, locale */)=> _macdTimeFmt(t);
        chart.macdTv = LightweightCharts.createChart(chart.macdContainer, {
          layout: { background: { color: '#0b1220' }, textColor: 'rgba(230,237,243,0.85)' },
          grid: { vertLines: { color: 'rgba(34,48,69,0.55)' }, horzLines: { color: 'rgba(34,48,69,0.55)' } },
          rightPriceScale: { borderColor: 'rgba(34,48,69,0.8)' },
          timeScale: {
            borderColor: 'rgba(34,48,69,0.8)',
            timeVisible: true,
            secondsVisible: (chart.tf === '1s' || chart.tf === '10s'),
            tickMarkFormatter: _macdTickFmt,
          },
          handleScroll: false,
          handleScale: false,
          localization: { timeFormatter: _macdTimeFmt },
        });
      } catch (e) {
        console.error('MACD chart create failed', e);
        chart.macdTv = null;
      }
      if (chart.macdTv) {
        try {
          // series
          chart.macdHistSeries = (typeof chart.macdTv.addHistogramSeries === 'function')
            ? chart.macdTv.addHistogramSeries({ priceScaleId:'', lastValueVisible:false })
            : (typeof chart.macdTv.addSeries === 'function' && LightweightCharts?.HistogramSeries)
              ? chart.macdTv.addSeries(LightweightCharts.HistogramSeries, { priceScaleId:'', lastValueVisible:false })
              : null;
          chart.macdLineSeries = (typeof chart.macdTv.addLineSeries === 'function')
            ? chart.macdTv.addLineSeries({ color:'rgba(255,212,0,0.9)', lineWidth:2 })
            : (typeof chart.macdTv.addSeries === 'function' && LightweightCharts?.LineSeries)
              ? chart.macdTv.addSeries(LightweightCharts.LineSeries, { color:'rgba(255,212,0,0.9)', lineWidth:2 })
              : null;
          chart.macdSignalSeries = (typeof chart.macdTv.addLineSeries === 'function')
            ? chart.macdTv.addLineSeries({ color:'rgba(51,161,255,0.9)', lineWidth:2 })
            : (typeof chart.macdTv.addSeries === 'function' && LightweightCharts?.LineSeries)
              ? chart.macdTv.addSeries(LightweightCharts.LineSeries, { color:'rgba(51,161,255,0.9)', lineWidth:2 })
              : null;
        } catch (e) {
          console.error('MACD series create failed', e);
        }

        // Sync main chart time scale -> MACD
        try {
          chart.tv.timeScale().subscribeVisibleLogicalRangeChange((range)=>{
            try { chart.macdTv?.timeScale?.().setVisibleLogicalRange?.(range); } catch {}
          });
        } catch {}
      }
    }
  } else {
    chart.macdWrap.style.display = 'none';
  }
}

function tvRenderIndicators(chart){
  if (!chart?._indDirty) return;
  chart._indDirty = false;
  tvEnsureIndicators(chart);
  const candles = _tvRenderableBars(chart);
  if (!candles.length) return;
  if (chart.emaSeries && chart.indEmaEl?.checked) {
    try { chart.emaSeries.setData(_computeEmaPoints(candles, chart.emaPeriod || 9)); } catch (e) { console.error('EMA setData failed', e); }
  }
  if (chart.smaSeries && chart.indSmaEl?.checked) {
    try { chart.smaSeries.setData(_computeSmaPoints(candles, chart.smaPeriod || 20)); } catch (e) { console.error('SMA setData failed', e); }
  }
  if (chart.vwapSeries && chart.indVwapEl?.checked) {
    try { chart.vwapSeries.setData(_computeVwapPoints(candles, chart.vwapPeriod || 0)); } catch (e) { console.error('VWAP setData failed', e); }
  }
  if (chart.indMacdEl?.checked && chart.macdTv) {
    const m = _computeMacdPoints(candles, chart.macdFast || 12, chart.macdSlow || 26, chart.macdSignal || 9);
    try { chart.macdLineSeries?.setData?.(m.macPts); } catch (e) { console.error('MACD line setData failed', e); }
    try { chart.macdSignalSeries?.setData?.(m.sigPts); } catch (e) { console.error('MACD signal setData failed', e); }
    try { chart.macdHistSeries?.setData?.(m.histPts); } catch (e) { console.error('MACD hist setData failed', e); }
  }
  tvResize(chart);
}

function flushPendingCandles(chart){
  if (!chart) return;
  if (!chart.pendingCandles || chart.pendingCandles.size === 0) return;
  if (playheadNs == null) return;
  const tfn = tfNs(chart.tf);
  // Only apply candles that are fully in the past relative to the playhead.
  const ready = [];
  for (const t of chart.pendingCandles.keys()){
    if (!Number.isFinite(t)) continue;
    if (Number(t) + tfn <= Number(playheadNs)) ready.push(Number(t));
  }
  if (!ready.length) return;
  ready.sort((a,b)=>a-b);
  for (const t of ready){
    const c = chart.pendingCandles.get(t);
    chart.pendingCandles.delete(t);
    // Don't overwrite the live candle for the current bucket.
    if (chart.liveBucket != null && c?.t === chart.liveBucket) continue;
    _upsertCandleRaw(chart, c);
  }
  chart._tvNeedsSetData = true;
  _scheduleRedraw(chart);
}

function _scheduleRedraw(chart){
  if (chart._redraw) return;
  // Timer-backed frame (see _requestFrame): when rAF is starved the series still gets its new bars,
  // and Lightweight Charts paints them on its own frame the moment the page is visible again.
  chart._redraw = _requestFrame(()=>{
    chart._redraw = null;
    drawChart(chart);
  });
}

function _upsertCandleRaw(chart, c){
  if (!chart || !c || !Number.isFinite(c.t)) return;
  const n = chart.candles.length;
  if (n === 0 || c.t > chart.candles[n-1].t) chart.candles.push(c);
  else if (c.t === chart.candles[n-1].t) chart.candles[n-1] = c;
  else {
    let lo=0, hi=n-1;
    while (lo<=hi){
      const mid=(lo+hi)>>1;
      if (chart.candles[mid].t < c.t) lo=mid+1;
      else if (chart.candles[mid].t > c.t) hi=mid-1;
      else { chart.candles[mid]=c; return; }
    }
    chart.candles.splice(lo,0,c);
  }
}

function updateChartFromTrade(chart, tsNs, price, size){
  if (!chart) return;
  if (!Number.isFinite(tsNs) || !Number.isFinite(price)) return;
  const tfn = tfNs(chart.tf);
  const bucket = Math.floor(tsNs / tfn) * tfn;
  const last = chart.candles.length ? chart.candles[chart.candles.length-1] : null;
  const vAdd = Number(size || 0);
  // A trade older than the newest bar (a rewind, or a late-arriving print) must not become the live
  // bucket. Assigning it unconditionally pinned liveBucket to a bar that is already closed, and
  // upsertCandle then discarded every incoming candle for that bucket forever -- the chart froze
  // while the book and tape kept moving.
  if (last && last.t > bucket) return;
  chart.liveBucket = bucket;
  if (last && last.t === bucket){
    last.c = price;
    last.h = Math.max(last.h, price);
    last.l = Math.min(last.l, price);
    last.v = Number(last.v || 0) + vAdd;
    _scheduleRedraw(chart);
    flushPendingCandles(chart);
    return;
  }
  if (last && last.t < bucket){
    const o = (last.c != null) ? last.c : price;
    chart.candles.push({t: bucket, o, h: price, l: price, c: price, v: vAdd});
    _scheduleRedraw(chart);
    flushPendingCandles(chart);
    return;
  }
  if (!last){
    chart.candles.push({t: bucket, o: price, h: price, l: price, c: price, v: vAdd});
    _scheduleRedraw(chart);
    flushPendingCandles(chart);
    return;
  }
}

// Chart manager (multiple charts)
const charts = new Map(); // id -> chartObj
let chartSeq = 0;

// ---------------- Order Entry (UI-only; no fills/PnL yet) ----------------
function makeEntryHtml(){
  return `
    <div class="entryWrap">
      <div class="entryGrid">
        <div class="lbl">Order</div>
        <select id="entry-ordtype">
          <option value="MKT">Market</option>
          <option value="LMT" selected>Limit</option>
          <option value="STOP">Stop</option>
          <option value="STOPLMT">Stop-Limit</option>
        </select>

        <div class="lbl">Shares</div>
        <input id="entry-shares" class="num" type="number" min="0" step="1" value="100"/>

        <div class="lbl">Limit</div>
        <div class="entryRow2">
          <input id="entry-lmt" class="num" type="number" step="0.001" placeholder="LMT Price"/>
          <div class="entrySmallBtns">
            <button class="wbtn" id="entry-px-bid" title="Set to current bid">Bid</button>
            <button class="wbtn" id="entry-px-ask" title="Set to current ask">Ask</button>
            <button class="wbtn" id="entry-px-mid" title="Set to mid">Mid</button>
            <button class="wbtn" id="entry-px-last" title="Set to last trade">Last</button>
          </div>
        </div>

        <div class="lbl">Stop</div>
        <input id="entry-stop" class="num" type="number" step="0.01" placeholder="Stop Trigger"/>

        <div class="lbl">Route</div>
        <input id="entry-route" placeholder="ROUTE (e.g. SMRTL)" />

        <div class="lbl"><label for="entry-display">Display size</label></div>
        <div class="entryRow2">
          <input id="entry-display" class="num" type="number" min="0" step="1" value="0" title="Shares shown on the book; 0 shows the full size"/>
          <span class="entryHint">0 = show full size</span>
        </div>
      </div>

      <div class="entryPreview" id="entry-preview" aria-live="polite"></div>

      <div class="entryBtns">
        <button id="entry-send-buy" class="entryBtn entryBuy">BUY</button>
        <button id="entry-send-sell" class="entryBtn entrySell">SELL</button>
      </div>

      <div class="entryMsg" id="entry-msg" role="alert"></div>
    </div>
  `;
}

/** One line summarising what the order would do: cost, current position, buying power left. */
function _entryPreviewParts(o){
  const { shares, px, posShares, posAvg, bpEnabled, bpLeft } = o || {};
  const out = [];
  const q = Math.floor(Number(shares) || 0);
  const est = (q > 0 && Number(px) > 0) ? q * Number(px) : null;
  out.push({ k: 'Est. cost', v: est == null ? '—' : `$${est.toFixed(2)}`, over: bpEnabled && est != null && bpLeft != null && est > bpLeft });
  const ps = Number(posShares) || 0;
  out.push({ k: 'Position', v: ps ? `${ps} sh @ ${Number(posAvg || 0).toFixed(4)}` : 'flat', over: false });
  if (bpEnabled) out.push({ k: 'Buying power left', v: bpLeft == null ? '—' : `$${Math.max(0, bpLeft).toFixed(0)}`, over: bpLeft != null && bpLeft <= 0 });
  return out;
}

function renderEntryPreview(){
  const el = $('entry-preview');
  if (!el || el.offsetParent === null) return;
  const sym = String($('symbol')?.value || '').trim().toUpperCase();
  const t = $('entry-ordtype')?.value || 'LMT';
  const px = _estimateBuyPxForOrder(t, $('entry-lmt')?.value, $('entry-stop')?.value);
  const p = positions.get(sym);
  const bpEnabled = _buyingPowerEnabled();
  const bpLeft = bpEnabled ? (_buyingPower() - _longNotional(sym) - _openBuyNotional(sym)) : null;
  const parts = _entryPreviewParts({ shares: $('entry-shares')?.value, px, posShares: p?.shares, posAvg: p?.avgCost, bpEnabled, bpLeft });
  el.innerHTML = parts.map(x=> `<span>${_escHtml(x.k)}: <b class="${x.over ? 'over' : ''}">${_escHtml(x.v)}</b></span>`).join('');
}

function setEntryMsg(msg, ok = false){
  const el = $('entry-msg');
  if (!el) return;
  el.textContent = msg || '';
  el.classList.toggle('ok', !!ok);
}

function initEntryWindow(){
  const ordEl = $('entry-ordtype');
  const sharesEl = $('entry-shares');
  const lmtEl = $('entry-lmt');
  const stopEl = $('entry-stop');
  const routeEl = $('entry-route');
  const buyBtn = $('entry-send-buy');
  const sellBtn = $('entry-send-sell');

  const setNum = (el, v)=>{
    if (!el) return;
    if (v == null || !Number.isFinite(Number(v))) return;
    el.value = String(Number(v));
    if (el === lmtEl) _applyLmtRoundingEl(lmtEl);
  };
  const bid = ()=> currentBook?.bids?.[0]?.[0];
  const ask = ()=> currentBook?.asks?.[0]?.[0];
  const mid = ()=>{
    const b = bid(), a = ask();
    if (b == null || a == null) return null;
    return (Number(b) + Number(a)) / 2;
  };
  const last = ()=> lastTrade?.price ?? null;

  $('entry-px-bid')?.addEventListener('click', (e)=>{ e.preventDefault(); setNum(lmtEl, bid()); });
  $('entry-px-ask')?.addEventListener('click', (e)=>{ e.preventDefault(); setNum(lmtEl, ask()); });
  $('entry-px-mid')?.addEventListener('click', (e)=>{ e.preventDefault(); setNum(lmtEl, mid()); });
  $('entry-px-last')?.addEventListener('click', (e)=>{ e.preventDefault(); setNum(lmtEl, last()); });

  const syncFields = ()=>{
    const t = ordEl?.value || 'LMT';
    const needsLmt = (t === 'LMT' || t === 'STOPLMT');
    const needsStop = (t === 'STOP' || t === 'STOPLMT');

    if (lmtEl) {
      lmtEl.disabled = !needsLmt;
      lmtEl.parentElement?.classList?.toggle('entryDisabled', !needsLmt);
    }
    if (stopEl) {
      stopEl.disabled = !needsStop;
      stopEl.classList.toggle('entryDisabled', !needsStop);
    }
  };

  ordEl?.addEventListener('change', syncFields);
  syncFields();
  lmtEl?.addEventListener('blur', ()=>_applyLmtRoundingEl(lmtEl));

  // Place order (simple MKT/LMT for now).
  const send = (forcedSide)=>{
    const symbol = $('symbol')?.value?.trim?.() ?? '';
    const side = forcedSide || 'BUY';
    const ordType = ordEl?.value || 'LMT';
    const shares = Number(sharesEl?.value || 0);
    if (ordType === 'LMT') _applyLmtRoundingEl(lmtEl);
    const lmt = lmtEl?.value ? Number(lmtEl.value) : null;
    const stop = stopEl?.value ? Number(stopEl.value) : null;
    const route = String(routeEl?.value || '').trim();
    const display = Number($('entry-display')?.value || 0);

    const fail = (m, el)=>{ setEntryMsg(m); setErr(`Entry: ${m}`); try { el?.focus?.(); } catch {} };
    if (!symbol) { fail('missing symbol', $('symbol')); return; }
    if (!Number.isFinite(shares) || shares <= 0) { fail('invalid share size', sharesEl); return; }
    if ((ordType === 'LMT' || ordType === 'STOPLMT') && (!Number.isFinite(lmt) || lmt == null)) { fail('limit price required', lmtEl); return; }
    if ((ordType === 'STOP' || ordType === 'STOPLMT') && (!Number.isFinite(stop) || stop == null)) { fail('stop trigger required', stopEl); return; }
    if (ordType !== 'MKT' && ordType !== 'LMT' && ordType !== 'STOP' && ordType !== 'STOPLMT') { fail('invalid order type'); return; }

    setErr('');
    setEntryMsg('');
    const errBefore = $('err')?.textContent || '';
    const placed = placeOrder({
      symbol,
      side,
      type: ordType,
      qty: Math.floor(shares),
      limitPx: (ordType === 'LMT' || ordType === 'STOPLMT') ? Number(lmt) : null,
      stopPx: (ordType === 'STOP' || ordType === 'STOPLMT') ? Number(stop) : null,
      route: route || null,
      display,
    });
    const errNow = $('err')?.textContent || '';
    if (placed == null && errNow && errNow !== errBefore) setEntryMsg(errNow.replace(/^Order: /, ''));
    else if (placed != null) setEntryMsg(`${side} ${Math.floor(shares)} ${symbol.toUpperCase()} ${ordType} sent (${placed})`, true);
    renderEntryPreview();
  };

  buyBtn?.addEventListener('click', (e)=>{ e.preventDefault(); send('BUY'); });
  sellBtn?.addEventListener('click', (e)=>{ e.preventDefault(); send('SELL'); });
  for (const el of [ordEl, sharesEl, lmtEl, stopEl]) el?.addEventListener('input', renderEntryPreview);
  ordEl?.addEventListener('change', renderEntryPreview);
  // Prices move with the replay; a slow poll keeps the estimate current without touching the hot path.
  setInterval(renderEntryPreview, 500);
  renderEntryPreview();
}

// ---------------- Positions / Portfolio (UI-only; no fills/PnL yet) ----------------
const POS_COLS_ALL = [
  { key: 'ticker', label: 'Ticker' },
  { key: 'open_pl', label: 'Open P/L' },
  { key: 'total_pl', label: 'Total P/L' },
  { key: 'cost', label: 'Cost Basis' },
  { key: 'shares', label: '# Shares' },
  { key: 'last', label: 'Last Price' },
  { key: 'plps', label: 'P/L / Sh' },
];
const POS_COLS_KEY = 'sim-pos-cols-v1';
let posCols = null; // array of keys

// positions: symbol -> { shares:number (signed; short negative), avgCost:number|null, realized:number }
const positions = new Map();

// orders + fills (simple simulator)
let _orderSeq = 0;
let _fillSeq = 0;
const orders = new Map(); // id -> order
let fills = []; // newest last; each: {id, orderId, ts_ns, symbol, side, qty, price, type}

// ---------------- Layout persistence ----------------
const LAYOUT_STORAGE_KEY = 'sim-layout-v1';
function _numPx(s, d=0){
  const v = parseFloat(String(s || '').replace('px',''));
  return Number.isFinite(v) ? v : d;
}
function captureLayout(){
  const wins = {};
  document.querySelectorAll('.win').forEach(w=>{
    const id = w.id;
    if (!id) return;
    // Windows explicitly "closed" via the X button should not be persisted in layout at all.
    if (w?.dataset?.closed === '1') return;
    // A maximized window is saved at its normal size so reloading doesn't strand it full-screen.
    let rr = null;
    try { rr = JSON.parse(w.dataset.restoreRect || 'null'); } catch {}
    wins[id] = {
      x: rr ? rr.x : _numPx(w.style.left, 0),
      y: rr ? rr.y : _numPx(w.style.top, 0),
      w: rr ? rr.w : _numPx(w.style.width, 420),
      h: rr ? rr.h : _numPx(w.style.height, 300),
      z: _numPx(w.style.zIndex, 0),
      hidden: (w.style.display === 'none'),
      min: w.classList.contains('wmin'),
    };
  });
  const chartLayouts = [];
  try {
    for (const ch of charts.values()){
      const w = ch?.win;
      if (!w) continue;
      if (w?.dataset?.closed === '1') continue;
      let rr = null;
      try { rr = JSON.parse(w.dataset.restoreRect || 'null'); } catch {}
      chartLayouts.push({
        id: ch.id,
        tf: ch.tf,
        x: rr ? rr.x : _numPx(w.style.left, 0),
        y: rr ? rr.y : _numPx(w.style.top, 0),
        w: rr ? rr.w : _numPx(w.style.width, 820),
        h: rr ? rr.h : _numPx(w.style.height, 680),
        min: w.classList.contains('wmin'),
      });
    }
  } catch {}
  return { version: 1, windows: wins, charts: chartLayouts };
}

function loadLayout(){
  try {
    if (typeof DISK_LAYOUT !== 'undefined' && DISK_LAYOUT && typeof DISK_LAYOUT === 'object') {
      return JSON.parse(JSON.stringify(DISK_LAYOUT));
    }
    const raw = localStorage.getItem(LAYOUT_STORAGE_KEY);
    return raw ? JSON.parse(raw) : null;
  } catch {
    return null;
  }
}

function applyLayoutToExistingWindows(layout){
  if (!layout || typeof layout !== 'object') return;
  const wins = layout.windows || {};
  for (const [id, r] of Object.entries(wins)){
    const w = document.getElementById(id);
    if (!w || !r) continue;
    if (Number.isFinite(Number(r.x))) w.style.left = `${Number(r.x)}px`;
    if (Number.isFinite(Number(r.y))) w.style.top = `${Number(r.y)}px`;
    if (Number.isFinite(Number(r.w))) w.style.width = `${Math.max(260, Number(r.w))}px`;
    if (Number.isFinite(Number(r.h))) w.style.height = `${Math.max(200, Number(r.h))}px`;
    if (r.hidden) w.style.display = 'none';
    if (r.min && !w.classList.contains('wmin')) toggleMinimizeWindow(w);
  }
}

let _layoutSaveTimer = null;
function scheduleLayoutSave(){
  if (_layoutSaveTimer) clearTimeout(_layoutSaveTimer);
  _layoutSaveTimer = setTimeout(()=>{
    try {
      const lay = captureLayout();
      localStorage.setItem(LAYOUT_STORAGE_KEY, JSON.stringify(lay));
      scheduleConfigSave('layout', lay);
    } catch {}
  }, 500);
}

// ---------------- Hotkeys manager ----------------
const HK_CONTEXTS = ['global','entry','chart','tape','l2'];
const HK_STORAGE_KEY = 'sim-hotkeys-v1';
const HK_DEFAULTS = {
  global: {
    'Shift+B': { cmd: 'trade.buy', args: {} },
    'Shift+S': { cmd: 'trade.sell', args: {} },
    'Shift+F': { cmd: 'risk.flatten_all', args: {} },
    'Shift+C': { cmd: 'risk.cancel_all_orders', args: {} },
  },
  entry: {
    'Enter': { cmd: 'trade.buy', args: {} },
    'Shift+Enter': { cmd: 'trade.sell', args: {} },
  },
  chart: {},
  tape: {},
  l2: {},
};

// Bindings introduced after hotkeys.json v2. They are merged into older saved files once (on the
// v2 -> v3 upgrade), and only onto chords that are still free, so nothing the user bound is lost.
const HK_V3_DEFAULTS = {
  global: {
    'Space': { cmd: 'replay.toggle', args: {} },
    'Alt+Left': { cmd: 'replay.back_1m', args: {} },
    'Alt+Right': { cmd: 'replay.fwd_1m', args: {} },
    'Alt+Shift+Left': { cmd: 'replay.back_5m', args: {} },
    'Alt+Shift+Right': { cmd: 'replay.fwd_5m', args: {} },
    '[': { cmd: 'replay.slower', args: {} },
    ']': { cmd: 'replay.faster', args: {} },
    'N': { cmd: 'replay.next_setup', args: {} },
  },
};
for (const [ctx, m] of Object.entries(HK_V3_DEFAULTS)) Object.assign(HK_DEFAULTS[ctx], m);

/** Adds HK_V3_DEFAULTS to bindings saved before v3, skipping chords or commands already in use. */
function _migrateHotkeyBindings(bindings, fromVersion){
  const out = JSON.parse(JSON.stringify(bindings || {}));
  if (Number(fromVersion || 0) >= 3) return out;
  for (const [ctx, m] of Object.entries(HK_V3_DEFAULTS)){
    out[ctx] = out[ctx] || {};
    const used = new Set(Object.values(out[ctx]).map(b=> b?.cmd));
    for (const [chord, b] of Object.entries(m)){
      if (out[ctx][chord] || used.has(b.cmd)) continue;
      out[ctx][chord] = JSON.parse(JSON.stringify(b));
    }
  }
  return out;
}

const BASE_COMMANDS = [
  { id: 'trade.buy', label: 'Buy (uses Order Entry settings)', contexts: ['global','entry'] },
  { id: 'trade.sell', label: 'Sell (uses Order Entry settings)', contexts: ['global','entry'] },
  { id: 'risk.flatten_all', label: 'Close all positions (flatten)', contexts: ['global'] },
  { id: 'risk.cancel_all_orders', label: 'Close all open orders (cancel all)', contexts: ['global'] },
  { id: 'replay.toggle', label: 'Play / pause', contexts: ['global'] },
  { id: 'replay.back_1m', label: 'Back 1 minute', contexts: ['global'] },
  { id: 'replay.fwd_1m', label: 'Forward 1 minute', contexts: ['global'] },
  { id: 'replay.back_5m', label: 'Back 5 minutes', contexts: ['global'] },
  { id: 'replay.fwd_5m', label: 'Forward 5 minutes', contexts: ['global'] },
  { id: 'replay.slower', label: 'Slower replay speed', contexts: ['global'] },
  { id: 'replay.faster', label: 'Faster replay speed', contexts: ['global'] },
  { id: 'replay.next_setup', label: 'Jump to next setup', contexts: ['global'] },
  { id: 'replay.skip_end', label: 'Skip to end of data', contexts: ['global'] },
  { id: 'layout.tile', label: 'Tile all windows', contexts: ['global'] },
  { id: 'layout.reset', label: 'Reset layout', contexts: ['global'] },
];

let hk = null; // bindings only: {context: {chord: {cmd,args}}}
let hkCustom = {}; // { "custom:foo": {label, contexts?, script?, alias?, args?, steps? } }
let hkFilter = '';
let hkTab = 'global';
let hkRecording = null; // {context, commandId}

function _clone(x){ return JSON.parse(JSON.stringify(x)); }

// ---------------- Commands (DAS-like scripting; saved to Configs/commands.json) ----------------
const CMD_STORAGE_KEY = 'sim-commands-v1';
const CMD_DEFAULTS = { version: 1, commands: [] }; // commands: [{id,name,script}]
let cmdState = null;
let cmdSelectedId = null;

function _normalizeCmdState(obj){
  const out = _clone(CMD_DEFAULTS);
  if (!obj || typeof obj !== 'object') return out;
  if (Number(obj.version || 0) !== 1) return out;
  const arr = Array.isArray(obj.commands) ? obj.commands : [];
  out.commands = arr
    .filter(x=>x && typeof x === 'object')
    .map(x=>({ id: String(x.id || ''), name: String(x.name || ''), script: String(x.script || '') }))
    .filter(x=> x.id && x.name);
  return out;
}

function _newCmdId(){
  return 'c_' + Math.random().toString(16).slice(2) + '_' + Date.now().toString(16);
}

function loadCommands(){
  try {
    if (typeof DISK_COMMANDS !== 'undefined' && DISK_COMMANDS && typeof DISK_COMMANDS === 'object') {
      return _normalizeCmdState(DISK_COMMANDS);
    }
    const raw = localStorage.getItem(CMD_STORAGE_KEY);
    const parsed = raw ? JSON.parse(raw) : null;
    return _normalizeCmdState(parsed);
  } catch {
    return _clone(CMD_DEFAULTS);
  }
}

// Initialize command state early so hotkeys/settings can see the catalog even if the Commands window is closed.
try { cmdState = loadCommands(); } catch { cmdState = _clone(CMD_DEFAULTS); }

function saveCommands(){
  if (!cmdState) return;
  try { localStorage.setItem(CMD_STORAGE_KEY, JSON.stringify(cmdState)); } catch {}
  try { scheduleConfigSave('commands', cmdState); } catch {}
  // Hotkeys UI includes a command catalog; refresh if it exists.
  try { renderHotkeys(); } catch {}
}

function _cmdCatalog(){
  const cmds = [];
  try {
    const arr = cmdState?.commands || [];
    for (const c of arr){
      const id = String(c?.id || '');
      const name = String(c?.name || id);
      if (!id) continue;
      cmds.push({ id: `das:${id}`, label: `CMD: ${name}`, contexts: ['global','entry'] });
    }
  } catch {}
  return cmds;
}

// ---------------- Global variables ($name), persisted to localStorage ----------------
const GLOBAL_VARS_KEY = 'sim-global-vars-v1';
let GLOBAL_VARS = null; // {lowerKey: any}

function _normGlobalName(name){
  const s = String(name || '').trim();
  if (!s) throw new Error('Global var name is required');
  const n = s.startsWith('$') ? s.slice(1) : s;
  if (!n) throw new Error('Global var name is required');
  return n.toLowerCase();
}

function _loadGlobalVars(){
  try {
    const raw = localStorage.getItem(GLOBAL_VARS_KEY);
    const parsed = raw ? JSON.parse(raw) : null;
    return (parsed && typeof parsed === 'object') ? parsed : {};
  } catch {
    return {};
  }
}

function _saveGlobalVars(){
  try { localStorage.setItem(GLOBAL_VARS_KEY, JSON.stringify(GLOBAL_VARS || {})); } catch {}
}

function getGlobalVar(name){
  if (!GLOBAL_VARS) GLOBAL_VARS = _loadGlobalVars();
  const k = _normGlobalName(name);
  return GLOBAL_VARS[k];
}

function setGlobalVar(name, value){
  if (!GLOBAL_VARS) GLOBAL_VARS = _loadGlobalVars();
  const k = _normGlobalName(name);
  GLOBAL_VARS[k] = value;
  _saveGlobalVars();
}

function delGlobalVar(name){
  if (!GLOBAL_VARS) GLOBAL_VARS = _loadGlobalVars();
  const k = _normGlobalName(name);
  delete GLOBAL_VARS[k];
  _saveGlobalVars();
}

function _normalizeHotkeysState(obj){
  // Accept:
  // - v1: bindings map {global:{...}, entry:{...}, ...}
  // - v2: {version:2, bindings:{...}, customCommands:{...}}
  const out = { version: 3, bindings: _clone(HK_DEFAULTS), customCommands: {} };
  if (!obj || typeof obj !== 'object') return out;
  if (obj.bindings && typeof obj.bindings === 'object') {
    out.bindings = _migrateHotkeyBindings(obj.bindings, obj.version);
    if (obj.customCommands && typeof obj.customCommands === 'object') out.customCommands = _clone(obj.customCommands);
    return out;
  }
  // v1
  out.bindings = _migrateHotkeyBindings(obj, 1);
  return out;
}

function exportHotkeysState(){
  return { version: 3, bindings: _clone(hk || HK_DEFAULTS), customCommands: _clone(hkCustom || {}) };
}

function _allCommands(){
  const cmds = [...BASE_COMMANDS, ..._cmdCatalog()];
  return cmds;
}

function _isTypingTarget(ev){
  const t = ev?.target;
  const tag = (t?.tagName || '').toLowerCase();
  if (tag === 'input' || tag === 'textarea' || tag === 'select') return true;
  if (t?.isContentEditable) return true;
  return false;
}

function _normalizeKey(k){
  if (!k) return '';
  if (k === ' ') return 'Space';
  if (k === 'Escape') return 'Esc';
  if (k === 'ArrowUp') return 'Up';
  if (k === 'ArrowDown') return 'Down';
  if (k === 'ArrowLeft') return 'Left';
  if (k === 'ArrowRight') return 'Right';
  if (k.length === 1) return k.toUpperCase();
  return k;
}

function chordFromEvent(ev){
  if (!ev) return null;
  const parts = [];
  if (ev.ctrlKey) parts.push('Ctrl');
  if (ev.metaKey) parts.push('Meta');
  if (ev.altKey) parts.push('Alt');
  if (ev.shiftKey) parts.push('Shift');
  const key = _normalizeKey(ev.key);
  if (!key || key === 'Control' || key === 'Shift' || key === 'Alt' || key === 'Meta') return null;
  parts.push(key);
  return parts.join('+');
}

function loadHotkeys(){
  try {
    if (typeof DISK_HOTKEYS !== 'undefined' && DISK_HOTKEYS && typeof DISK_HOTKEYS === 'object') {
      const st = _normalizeHotkeysState(DISK_HOTKEYS);
      hkCustom = st.customCommands || {};
      return _clone(st.bindings);
    }
    const raw = localStorage.getItem(HK_STORAGE_KEY);
    const parsed = raw ? JSON.parse(raw) : null;
    if (parsed && typeof parsed === 'object') {
      const st = _normalizeHotkeysState(parsed);
      hkCustom = st.customCommands || {};
      return _clone(st.bindings);
    }
  } catch {}
  hkCustom = {};
  return JSON.parse(JSON.stringify(HK_DEFAULTS));
}
function saveHotkeys(){
  const state = exportHotkeysState();
  try { localStorage.setItem(HK_STORAGE_KEY, JSON.stringify(state)); } catch {}
  try { scheduleConfigSave('hotkeys', state); } catch {}
}
function resetHotkeysToDefault(){
  hk = JSON.parse(JSON.stringify(HK_DEFAULTS));
  hkCustom = {};
  saveHotkeys();
  renderHotkeys();
}

// Disk config save (debounced)
let _cfgSaveTimers = {};
function scheduleConfigSave(name, data){
  const key = String(name || '');
  if (!key) return;
  if (_cfgSaveTimers[key]) clearTimeout(_cfgSaveTimers[key]);
  _cfgSaveTimers[key] = setTimeout(async ()=>{
    try {
      await fetch('/api/config/save', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name: key, data }),
      });
    } catch {}
  }, 350);
}

function _knownCmd(cmd){
  if (!cmd) return false;
  if (String(cmd).startsWith('custom:')) return true;
  if (String(cmd).startsWith('das:')) return true;
  return BASE_COMMANDS.some(c=>c.id === cmd);
}

function findHotkeyWarnings(){
  const out = [];
  for (const ctx of HK_CONTEXTS){
    const map = hk?.[ctx] || {};
    for (const [ch, b] of Object.entries(map)){
      const cmd = b?.cmd;
      if (!_knownCmd(cmd)) out.push({ctx, chord: ch, cmd, kind:'unknown'});
      // shadow warning: chord differs between ctx and global
      if (ctx !== 'global' && hk?.global?.[ch] && hk.global[ch]?.cmd !== cmd) {
        out.push({ctx, chord: ch, cmd, kind:'shadows global'});
      }
    }
  }
  for (const cmd of ['trade.buy', 'trade.sell']){
    if (!Object.values(hk?.global || {}).some(b=> b?.cmd === cmd)) out.push({ctx: 'global', chord: '—', cmd, kind: 'no hotkey'});
  }
  return out;
}

function _cmdLabel(id){
  return _allCommands().find(c=> c.id === id)?.label ?? String(id || '');
}

function executeCommand(cmdId, args){
  const id = String(cmdId || '');
  if (id === 'trade.buy') { document.getElementById('entry-send-buy')?.click?.(); return; }
  if (id === 'trade.sell') { document.getElementById('entry-send-sell')?.click?.(); return; }
  if (id.startsWith('das:')) {
    const cid = id.slice(4);
    const c = (cmdState?.commands || []).find(x=>String(x?.id||'') === cid) || null;
    if (!c) { setErr(`Unknown DAS command: ${id}`); return; }
    try { runDasScript(String(c.script || ''), { name: String(c.name||cid), id: cid }); }
    catch (e) { setErr(`Command failed: ${e?.message ?? e}`); }
    return;
  }
  const replayCmds = {
    'replay.toggle': ()=>togglePlay(),
    'replay.back_1m': ()=>jumpBySeconds(-60),
    'replay.fwd_1m': ()=>jumpBySeconds(60),
    'replay.back_5m': ()=>jumpBySeconds(-300),
    'replay.fwd_5m': ()=>jumpBySeconds(300),
    'replay.slower': ()=>stepSpeed(-1),
    'replay.faster': ()=>stepSpeed(1),
    'replay.next_setup': ()=>doNextSetup(),
    'replay.skip_end': ()=>{ if (!blindMode) doSkipToEnd(true); },
    'layout.tile': ()=>tileWindows(),
    'layout.reset': ()=>resetLayout(),
  };
  if (replayCmds[id]) { replayCmds[id](); return; }
  if (id === 'risk.cancel_all_orders') {
    const nowNs = (playheadNs ?? loadedStartNs ?? null);
    for (const o of orders.values()){
      if (o && (o.status === 'open' || o.status === 'partial')) cancelOrder(o.id, nowNs);
    }
    renderOpenOrders();
    setStatus('Cancelled all open orders');
    return;
  }
  if (id === 'risk.flatten_all') {
    let did = 0;
    for (const [sym, p] of positions.entries()){
      const sh = Number(p?.shares ?? 0);
      if (!Number.isFinite(sh) || sh === 0) continue;
      const side = (sh > 0) ? 'SELL' : 'BUY';
      const qty = Math.abs(Math.floor(sh));
      const px = _bestPxForMarket(side);
      if (px == null) continue;
      placeOrder({ symbol: sym, side, type:'MKT', qty, limitPx:null, display:0 });
      did += 1;
    }
    setStatus(did ? 'Flattened positions (best-effort)' : 'No positions to flatten (or no price feed)');
    return;
  }
  if (id.startsWith('custom:')) {
    const meta = hkCustom?.[id] || null;
    // minimal safe "custom command" model:
    // - alias: run a single known command id
    // - steps: [{cmd,args}] (runs sequentially)
    try {
      const seen = new Set();
      const run = (cmd, a)=>{
        const cid = String(cmd || '');
        if (!cid) return;
        if (seen.has(cid)) { setErr(`Custom command loop: ${cid}`); return; }
        seen.add(cid);
        if (cid.startsWith('custom:')) {
          const m2 = hkCustom?.[cid] || null;
          if (Array.isArray(m2?.steps) && m2.steps.length) {
            for (const st of m2.steps) run(st?.cmd, st?.args);
            return;
          }
          if (m2?.alias) { run(m2.alias, m2?.args || {}); return; }
          setStatus(`Custom command invoked: ${cid}`);
          return;
        }
        executeCommand(cid, a || {});
      };
      if (Array.isArray(meta?.steps) && meta.steps.length) {
        for (const st of meta.steps) run(st?.cmd, st?.args);
        return;
      }
      if (meta?.alias) { run(meta.alias, meta?.args || {}); return; }
    } catch {}
    setStatus(`Custom command invoked: ${id}`);
    return;
  }
  setErr(`Unknown command: ${id}`);
}

// ---------------- DAS-like script execution (client-side) ----------------
function _splitStatements(src){
  const s = String(src || '');
  const out = [];
  let buf = '';
  let depth = 0;
  for (let i=0;i<s.length;i++){
    const ch = s[i];
    if (ch === '(') depth += 1;
    if (ch === ')') depth = Math.max(0, depth - 1);
    if ((ch === ';' || ch === ',') && depth === 0){
      if (buf.trim()) out.push(buf.trim());
      buf = '';
      continue;
    }
    buf += ch;
  }
  if (buf.trim()) out.push(buf.trim());
  return out;
}

function _tokenizeExpr(src){
  const s = String(src || '');
  const toks = [];
  let i = 0;
  const isWS = (c)=> /\s/.test(c);
  const isNumStart = (c)=> (/\d/.test(c) || (c === '.' && i+1 < s.length && /\d/.test(s[i+1])));
  const isIdStart = (c)=> /[A-Za-z_$]/.test(c);
  while (i < s.length){
    const c = s[i];
    if (isWS(c)) { i++; continue; }
    if (c === '(' || c === ')'){ toks.push({k:c, v:c}); i++; continue; }
    if (c === '+' || c === '-' || c === '*' || c === '/'){ toks.push({k:'op', v:c}); i++; continue; }
    if (isNumStart(c)){
      let j = i;
      while (j < s.length && /[\d.]/.test(s[j])) j++;
      const txt = s.slice(i, j);
      const v = Number(txt);
      if (!Number.isFinite(v)) throw new Error(`Invalid number: ${txt}`);
      toks.push({k:'num', v});
      i = j;
      continue;
    }
    if (isIdStart(c)){
      let j = i+1;
      while (j < s.length && /[A-Za-z0-9_$]/.test(s[j])) j++;
      toks.push({k:'id', v: s.slice(i, j)});
      i = j;
      continue;
    }
    throw new Error(`Unexpected character in expression: '${c}'`);
  }
  return toks;
}

function _evalExpr(expr, envGet){
  const toks = _tokenizeExpr(expr);
  const out = [];
  const ops = [];
  const prec = {'u+':3,'u-':3,'*':2,'/':2,'+':1,'-':1};
  const isOpTok = (t)=> t && t.k === 'op';
  let prev = null;
  for (const t of toks){
    if (t.k === 'num' || t.k === 'id') { out.push(t); prev = t; continue; }
    if (t.k === '(') { ops.push(t); prev = t; continue; }
    if (t.k === ')'){
      while (ops.length && ops[ops.length-1].k !== '(') out.push(ops.pop());
      if (!ops.length) throw new Error('Mismatched parentheses');
      ops.pop();
      prev = t;
      continue;
    }
    if (isOpTok(t)){
      let op = t.v;
      const unary = (!prev || (prev.k === 'op') || (prev.k === '('));
      if (unary && (op === '+' || op === '-')) op = (op === '+') ? 'u+' : 'u-';
      while (ops.length){
        const top = ops[ops.length-1];
        if (top.k === '(') break;
        const topOp = top.v;
        if ((prec[topOp] ?? 0) >= (prec[op] ?? 0)) out.push(ops.pop());
        else break;
      }
      ops.push({k:'op', v: op});
      prev = t;
      continue;
    }
    throw new Error('Invalid expression token');
  }
  while (ops.length){
    const top = ops.pop();
    if (top.k === '(') throw new Error('Mismatched parentheses');
    out.push(top);
  }
  const st = [];
  for (const t of out){
    if (t.k === 'num'){ st.push(Number(t.v)); continue; }
    if (t.k === 'id'){
      const v = envGet(String(t.v||'').toLowerCase());
      if (!Number.isFinite(Number(v))) throw new Error(`Variable '${t.v}' is not numeric`);
      st.push(Number(v));
      continue;
    }
    if (t.k === 'op'){
      const op = t.v;
      if (op === 'u+' || op === 'u-'){
        const a = st.pop();
        if (!Number.isFinite(a)) throw new Error('Bad unary operand');
        st.push(op === 'u-' ? -a : +a);
        continue;
      }
      const b = st.pop();
      const a = st.pop();
      if (!Number.isFinite(a) || !Number.isFinite(b)) throw new Error('Bad operands');
      if (op === '+') st.push(a + b);
      else if (op === '-') st.push(a - b);
      else if (op === '*') st.push(a * b);
      else if (op === '/') st.push(a / b);
      else throw new Error(`Unknown op ${op}`);
      continue;
    }
  }
  if (st.length !== 1) throw new Error('Invalid expression');
  return st[0];
}

function _envSnapshot(){
  const bidPx = ()=> currentBook?.bids?.[0]?.[0] ?? null;
  const askPx = ()=> currentBook?.asks?.[0]?.[0] ?? null;
  const frozenAsk = (askPx() == null ? null : Number(askPx()));
  const frozenBid = (bidPx() == null ? null : Number(bidPx()));
  const getTicker = ()=> String(document.getElementById('symbol')?.value?.trim?.() ?? '').toUpperCase();
  const getPosShares = ()=>{
    const sym = getTicker();
    const p = positions.get(sym);
    return p ? Number(p.shares ?? 0) : 0;
  };
  const getCostBasis = ()=>{
    const sym = getTicker();
    const p = positions.get(sym);
    const c = (p && p.avgCost != null) ? Number(p.avgCost) : null;
    return (c == null || !Number.isFinite(c)) ? null : c;
  };
  return {
    get: (name)=>{
      const n = String(name||'').toLowerCase();
      if (n === 'ask') return frozenAsk;
      if (n === 'bid') return frozenBid;
      if (n === 'last') return Number(lastTrade?.price ?? null);
      if (n === 'hi') return (sessionStats?.hi == null) ? null : Number(sessionStats.hi);
      if (n === 'lo') return (sessionStats?.lo == null) ? null : Number(sessionStats.lo);
      if (n === 'open') return (sessionStats?.open == null) ? null : Number(sessionStats.open);
      if (n === 'pcl') return (sessionStats?.pcl == null) ? null : Number(sessionStats.pcl);
      if (n === 'l2bid') return frozenBid;
      if (n === 'l2ask') return frozenAsk;
      if (n === 'buypower') return _buyingPower();
      if (n === 'ticker') return getTicker();
      if (n === 'position') return getPosShares();
      if (n === 'pos') return getPosShares();
      if (n === 'costbasis') return getCostBasis();
      if (n === 'shares') return Number(document.getElementById('entry-shares')?.value || 0);
      if (n === 'share') return Number(document.getElementById('entry-shares')?.value || 0);
      if (n === 'lmtprice') return Number(document.getElementById('entry-lmt')?.value || 0);
      if (n === 'price') return Number(document.getElementById('entry-lmt')?.value || 0);
      if (n === 'stopprice') return Number(document.getElementById('entry-stop')?.value || 0);
      if (n === 'route') return String(document.getElementById('entry-route')?.value || '');
      if (n === 'stoptype') return String(document.getElementById('entry-ordtype')?.value || '');
      // Global vars ($name), case-insensitive
      if (n.startsWith('$')) return getGlobalVar(n);
      throw new Error(`Unknown variable: ${name}`);
    },
    set: (name, v)=>{
      const n = String(name||'').toLowerCase();
      if (n === 'shares') { const el=document.getElementById('entry-shares'); if (el) el.value=String(Math.max(0, Math.floor(Number(v)))); return; }
      if (n === 'share') { const el=document.getElementById('entry-shares'); if (el) el.value=String(Math.max(0, Math.floor(Number(v)))); return; }
      if (n === 'lmtprice') { const el=document.getElementById('entry-lmt'); if (el) { el.value=String(Number(v)); _applyLmtRoundingEl(el); } return; }
      if (n === 'price') { const el=document.getElementById('entry-lmt'); if (el) { el.value=String(Number(v)); _applyLmtRoundingEl(el); } return; }
      if (n === 'stopprice') { const el=document.getElementById('entry-stop'); if (el) el.value=String(Number(v)); return; }
      if (n === 'route') { const el=document.getElementById('entry-route'); if (el) el.value=String(v); return; }
      if (n === 'stoptype') {
        const el=document.getElementById('entry-ordtype');
        if (el) {
          el.value = String(v).toUpperCase();
          // best-effort: trigger field enable/disable updates
          try { el.dispatchEvent(new Event('change', {bubbles:true})); } catch {}
        }
        return;
      }
      if (n.startsWith('$')) { setGlobalVar(n, v); return; }
      throw new Error(`Variable '${name}' is read-only`);
    },
  };
}

async function validateDasScriptRemote(src){
  try {
    const res = await fetch('/api/commands/validate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ script: String(src||'') }),
    });
    return await res.json();
  } catch (e) {
    return { ok:false, errors:[{message: `Validate failed: ${e?.message ?? e}`, line:1, col:1}] };
  }
}

function runDasScript(src, meta){
  const env = _envSnapshot();
  const parts = _splitStatements(src);
  for (const st of parts){
    const s = String(st || '').trim();
    if (!s) continue;
    const up = s.toUpperCase();
    if (up === 'BUY') { document.getElementById('entry-send-buy')?.click?.(); continue; }
    if (up === 'SELL') { document.getElementById('entry-send-sell')?.click?.(); continue; }
    if (up === 'CANCELALL' || up === 'CANCEL_ALL' || up === 'CANCELALLORDERS') { executeCommand('risk.cancel_all_orders', {}); continue; }

    // SetVar(name, value) / DelVar(name)
    if (/^SETVAR\s*\(/i.test(s) || /^DELVAR\s*\(/i.test(s)) {
      const m = s.match(/^([A-Za-z_][A-Za-z0-9_]*)\s*\(([\s\S]*)\)\s*$/);
      if (!m) throw new Error(`Invalid call syntax: '${s}'`);
      const fn = String(m[1]||'').toUpperCase();
      const argsRaw = String(m[2]||'');
      // naive split on comma at depth 0 (parens only)
      const args = [];
      let buf = '', depth = 0;
      for (let i=0;i<argsRaw.length;i++){
        const ch = argsRaw[i];
        if (ch === '(') depth += 1;
        if (ch === ')') depth = Math.max(0, depth - 1);
        if (ch === ',' && depth === 0){
          args.push(buf.trim()); buf=''; continue;
        }
        buf += ch;
      }
      if (buf.trim()) args.push(buf.trim());
      const parseName = (x)=>{
        const t = String(x||'').trim();
        const q = t.match(/^["']([\s\S]*)["']$/);
        return q ? q[1] : t;
      };
      if (fn === 'DELVAR'){
        if (args.length !== 1) throw new Error('DelVar(name) expects 1 argument');
        delGlobalVar(parseName(args[0]));
        continue;
      }
      if (fn === 'SETVAR'){
        if (args.length !== 2) throw new Error('SetVar(name, value) expects 2 arguments');
        const nm = parseName(args[0]);
        const rhs = String(args[1]||'').trim();
        const q = rhs.match(/^["']([\s\S]*)["']$/);
        const val = q ? q[1] : _evalExpr(rhs, (n)=>env.get(n));
        setGlobalVar(nm, val);
        continue;
      }
    }

    const eq = s.indexOf('=');
    if (eq < 0) throw new Error(`Expected assignment or command: '${s}'`);
    const lhs = s.slice(0, eq).trim().toLowerCase();
    const rhs = s.slice(eq+1).trim();
    // $globals: allow string literals or numeric expressions
    if (lhs.startsWith('$')){
      const q = rhs.match(/^["']([\s\S]*)["']$/);
      const val = q ? q[1] : _evalExpr(rhs, (n)=>env.get(n));
      env.set(lhs, val);
      continue;
    }

    // string-like assignments (order-entry props)
    const strWritable = new Set(['route','stoptype']);
    if (strWritable.has(lhs)){
      const q = rhs.match(/^["']([\s\S]*)["']$/);
      env.set(lhs, q ? q[1] : rhs);
      continue;
    }

    const writable = new Set(['shares','share','lmtprice','price','stopprice']);
    if (!writable.has(lhs)) throw new Error(`Variable '${lhs}' is not writable`);
    const val = _evalExpr(rhs, (n)=>env.get(n));
    env.set(lhs, val);
  }
  setStatus(meta?.name ? `Ran command: ${meta.name}` : 'Ran command');
}

function handleHotkey(ev){
  if (!hk) hk = loadHotkeys();
  if (!ev) return;
  if (hkRecording && ev.key === 'Escape') {
    hkRecording = null;
    document.getElementById('hkOverlay')?.style && (document.getElementById('hkOverlay').style.display = 'none');
    ev.preventDefault();
    return;
  }
  if (_isTypingTarget(ev)) return;

  // record mode has priority
  if (hkRecording){
    const ch = chordFromEvent(ev);
    if (!ch) return;
    ev.preventDefault();
    ev.stopPropagation();
    const ctx = hkRecording.context;
    const cmd = hkRecording.commandId;
    hk[ctx] = hk[ctx] || {};
    const prev = hk[ctx][ch]?.cmd;
    hk[ctx][ch] = { cmd, args: {} };
    saveHotkeys();
    hkRecording = null;
    document.getElementById('hkOverlay').style.display = 'none';
    renderHotkeys();
    setStatus(prev && prev !== cmd ? `Rebound ${ch} (${ctx}) from ${prev} → ${cmd}` : `Bound ${cmd} (${ctx}) to ${ch}`);
    return;
  }

  const ch = chordFromEvent(ev);
  if (!ch) return;
  const ctx = activeContext || 'global';
  const b = hk?.[ctx]?.[ch] || hk?.global?.[ch];
  if (!b) return;
  ev.preventDefault();
  try { executeCommand(b.cmd, b.args || {}); } catch (e) { setErr(`Hotkey failed: ${e?.message ?? e}`); }
}
window.addEventListener('keydown', handleHotkey, true);

function makeHotkeysHtml(){
  const tabBtns = HK_CONTEXTS.map(c=>`<button class="hkTab" data-ctx="${c}">${c.toUpperCase()}</button>`).join('');
  return `
    <div class="hkWrap">
      <div class="hkTop">
        <input id="hkFilter" placeholder="Search commands…" />
        <div class="hkTabs">${tabBtns}</div>
        <div style="flex:1;"></div>
        <button class="wbtn" id="hkReset" title="Reset to defaults">Reset</button>
      </div>
      <div id="hkWarns" class="entryHint"></div>
      <div style="flex:1 1 auto; min-height:0; overflow:auto;">
        <table class="posTable">
          <thead>
            <tr>
              <th>Command</th>
              <th>Binding</th>
              <th>Context</th>
              <th></th>
            </tr>
          </thead>
          <tbody id="hkBody"></tbody>
        </table>
      </div>
      <div class="setSection">
        <div class="setRow">
          <div style="color:var(--muted); font-size:12px; font-weight:900;">Hotkeys</div>
          <div style="flex:1;"></div>
          <button class="wbtn" id="hkSaveAs" title="Save hotkeys to a custom file">Save As…</button>
        </div>
        <div style="height:8px;"></div>
        <div class="setHint">
          Create scripts in the <code>Commands</code> window; they appear here as “CMD: name” ready to bind.
        </div>
      </div>
    </div>
    <div class="hkOverlay" id="hkOverlay">
      <div class="hkModal">
        <div class="title">Record a hotkey</div>
        <div class="big" id="hkRecText">Press a key combo…</div>
        <div class="small">Press Esc to cancel. This will overwrite any existing binding in this context.</div>
      </div>
    </div>
  `;
}

function renderHotkeys(){
  if (!hk) hk = loadHotkeys();
  const body = document.getElementById('hkBody');
  const warns = document.getElementById('hkWarns');
  if (!body || !warns) return;

  document.querySelectorAll('.hkTab').forEach(b=>{
    const c = b.getAttribute('data-ctx');
    b.classList.toggle('on', c === hkTab);
  });

  const ws = findHotkeyWarnings();
  warns.innerHTML = ws.length
    ? `<span class="hkWarn">Warnings:</span> ` + ws.slice(0,6).map(x=> _escHtml(x.kind === 'no hotkey'
        ? `${_cmdLabel(x.cmd)} has no global hotkey`
        : `[${x.ctx}] ${x.chord} → ${_cmdLabel(x.cmd)} (${x.kind})`)).join(' · ')
    : 'Tip: click a window (Entry/Chart/Tape/L2) to activate that hotkey context.';

  const q = String(hkFilter || '').trim().toLowerCase();
  const allowed = _allCommands().filter(c=> c.contexts.includes(hkTab));
  const ctxMap = hk?.[hkTab] || {};

  const rows = [];
  for (const c of allowed){
    // reverse lookup binding(s)
    const bindings = [];
    for (const [ch, b] of Object.entries(ctxMap)){
      if (b?.cmd === c.id) bindings.push(ch);
    }
    const binding = bindings.length ? bindings.join(', ') : '';
    const text = (c.label + ' ' + c.id + ' ' + binding).toLowerCase();
    if (q && !text.includes(q)) continue;
    const essential = (c.id === 'trade.buy' || c.id === 'trade.sell') && hkTab === 'global';
    const unbound = essential
      ? `<span class="hkWarn" title="No global hotkey sends this order">unbound</span>`
      : `<span class="entryHint">(unbound)</span>`;
    rows.push(`
      <tr>
        <td title="${_escHtml(c.id)}"><div style="font-weight:900;">${_escHtml(c.label)}</div></td>
        <td>${binding ? `<span class="hkBadge">${_escHtml(binding)}</span>` : unbound}</td>
        <td>${_escHtml(hkTab.toUpperCase())}</td>
        <td style="display:flex; gap:8px; justify-content:flex-end;">
          <button class="wbtn" data-act="rec" data-cmd="${_escHtml(c.id)}">Record</button>
          <button class="wbtn" data-act="clr" data-cmd="${_escHtml(c.id)}">Clear</button>
        </td>
      </tr>
    `);
  }
  body.innerHTML = rows.join('');

  body.querySelectorAll('button[data-act="rec"]').forEach(btn=>{
    btn.addEventListener('click', (e)=>{
      e.preventDefault();
      const cmd = btn.getAttribute('data-cmd');
      hkRecording = { context: hkTab, commandId: cmd };
      document.getElementById('hkOverlay').style.display = 'flex';
      document.getElementById('hkRecText').textContent = `Press keys for ${cmd} (${hkTab.toUpperCase()})…`;
    });
  });
  body.querySelectorAll('button[data-act="clr"]').forEach(btn=>{
    btn.addEventListener('click', (e)=>{
      e.preventDefault();
      const cmd = btn.getAttribute('data-cmd');
      for (const [ch, b] of Object.entries(ctxMap)){
        if (b?.cmd === cmd) delete ctxMap[ch];
      }
      hk[hkTab] = ctxMap;
      saveHotkeys();
      renderHotkeys();
    });
  });

}

function initHotkeysWindow(){
  hk = loadHotkeys();
  const f = document.getElementById('hkFilter');
  f?.addEventListener('input', ()=>{
    hkFilter = f.value || '';
    renderHotkeys();
  });
  document.getElementById('hkReset')?.addEventListener('click', (e)=>{
    e.preventDefault();
    resetHotkeysToDefault();
  });
  document.querySelectorAll('.hkTab').forEach(b=>{
    b.addEventListener('click', (e)=>{
      e.preventDefault();
      hkTab = b.getAttribute('data-ctx') || 'global';
      renderHotkeys();
    });
  });
  document.getElementById('hkSaveAs')?.addEventListener('click', async (e)=>{
    e.preventDefault();
    try {
      await saveConfigAs('hotkeys', exportHotkeysState(), 'hotkeys.custom.json');
    } catch (err) {
      setErr(String(err?.message ?? err));
    }
  });
  document.getElementById('hkOverlay')?.addEventListener('click', (e)=>{
    if (e.target?.id === 'hkOverlay') {
      hkRecording = null;
      document.getElementById('hkOverlay').style.display = 'none';
    }
  });
  renderHotkeys();
}

// ---------------- Settings ----------------
let settingsTab = 'hotkeys'; // hotkeys | trading | layout | about

async function saveConfigAs(kind, data, suggestedFilename){
  const def = String(suggestedFilename || `${kind}.json`);
  const filename = prompt(`Save ${kind} as… (will be written under Configs/)`, def);
  if (!filename) return;
  const res = await fetch('/api/config/save_as', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ kind, filename, data }),
  });
  const j = await res.json().catch(()=>null);
  if (!res.ok) throw new Error(j?.detail || `Save failed (${res.status})`);
  setStatus(`Saved ${kind} as ${j?.filename || filename}`);
}

function makeSettingsHtml(){
  return `
    <div class="setWrap">
      <div class="setNav">
        <div class="setNavTitle">Settings</div>
        <button class="setTab" data-tab="hotkeys">Hotkeys</button>
        <button class="setTab" data-tab="trading">Trading</button>
        <button class="setTab" data-tab="layout">Layout</button>
        <button class="setTab" data-tab="about">About</button>
      </div>
      <div class="setMain">
        <div class="setPane" id="set-pane-hotkeys">
          ${makeHotkeysHtml()}
        </div>
        <div class="setPane" id="set-pane-trading" style="display:none;">
          <div class="setSection">
            <div style="color:var(--muted); font-size:12px; font-weight:900;">Trading</div>
            <div style="height:10px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              <input type="checkbox" id="set-allow-shorting"/>
              Allow shorting (SELL can open a short position)
            </label>
            <div style="height:8px;"></div>
            <div class="setHint">
              If disabled, any order that would take your position below 0 shares is rejected (including from hotkeys).
            </div>
            <div style="height:14px;"></div>
            <div style="height:1px; background: rgba(34,48,69,0.65);"></div>
            <div style="height:14px;"></div>
            <div style="color:var(--muted); font-size:12px; font-weight:900;">Buying Power</div>
            <div style="height:10px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              <input type="checkbox" id="set-bp-enabled"/>
              Enforce max long buying power
            </label>
            <div style="height:8px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              Max long ($)
              <input id="set-bp" class="num" type="number" min="0" step="1" value="1800" style="width:120px;"/>
            </label>
            <div style="height:8px;"></div>
            <div class="setHint">
              When enabled, BUY orders that would increase net long exposure above this limit are rejected (uses best-effort estimates).
            </div>
            <div style="height:14px;"></div>
            <div style="height:1px; background: rgba(34,48,69,0.65);"></div>
            <div style="height:14px;"></div>
            <div style="color:var(--muted); font-size:12px; font-weight:900;">Execution Realism</div>
            <div style="height:10px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              <input type="checkbox" id="set-latency-enabled"/>
              Simulate order-routing latency
            </label>
            <div style="height:8px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              Latency (ms)
              <input id="set-latency-ms" class="num" type="number" min="0" step="10" value="150" style="width:120px;"/>
            </label>
            <div style="height:8px;"></div>
            <div class="setHint">
              Orders match the book as it actually is <em>latency</em> ms after you click — not the price you saw. Punishes chasing fast movers.
            </div>
            <div style="height:14px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              <input type="checkbox" id="set-slippage-enabled"/>
              Simulate size-based slippage
            </label>
            <div style="height:8px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              Base slippage (ticks)
              <input id="set-slippage-ticks" class="num" type="number" min="0" step="1" value="1" style="width:120px;"/>
            </label>
            <div style="height:8px;"></div>
            <div class="setHint">
              Market orders that exhaust the visible Level 2 book sweep deeper at a worse price. Slippage scales with how far your size exceeds displayed depth.
            </div>
            <div style="height:14px;"></div>
            <div style="height:1px; background: rgba(34,48,69,0.65);"></div>
            <div style="height:14px;"></div>
            <div style="color:var(--muted); font-size:12px; font-weight:900;">Risk Rails</div>
            <div style="height:10px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              <input type="checkbox" id="set-maxloss-enabled"/>
              Enforce daily max loss (lockout)
            </label>
            <div style="height:8px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              Max loss ($)
              <input id="set-maxloss" class="num" type="number" min="1" step="10" value="100" style="width:120px;"/>
            </label>
            <div style="height:8px;"></div>
            <div class="setHint">
              Once realized P&amp;L hits the cap, only orders that reduce an existing position are accepted — you can always flatten, never add risk. Trains the same discipline a real account enforces.
            </div>
            <div style="height:14px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              <input type="checkbox" id="set-hide-pnl"/>
              Hide open P&amp;L while trading
            </label>
            <div style="height:8px;"></div>
            <div class="setHint">
              Masks the dollar P&amp;L columns in Positions and History (shares and cost stay visible). Manage the trade off the chart, not the blotter; the practice summary still shows the real numbers.
            </div>
            <div style="height:14px;"></div>
            <label class="hint" style="display:flex; align-items:center; gap:10px;">
              <input type="checkbox" id="set-fill-sound"/>
              Play a sound on fills
            </label>
            <div style="height:8px;"></div>
            <div class="setHint">Every fill, partial and rejection also shows a notification in the bottom-right corner.</div>
          </div>
        </div>
        <div class="setPane" id="set-pane-layout" style="display:none;">
          <div class="setSection">
            <div class="setRow">
              <div style="color:var(--muted); font-size:12px; font-weight:900;">Layout</div>
              <div style="flex:1;"></div>
              <button class="wbtn" id="layoutSaveAs" title="Save the current layout to a custom file">Save As…</button>
            </div>
            <div style="height:10px;"></div>
            <div class="setRow">
              <button class="wbtn primary" data-layout="trading" title="Book, tape, charts, order entry, positions and orders">Trading preset</button>
              <button class="wbtn primary" data-layout="review" title="Charts, bot run and trade history">Review preset</button>
              <button class="wbtn" data-layout="tile" title="Arrange every open window in a grid">Tile windows</button>
              <button class="wbtn" data-layout="reset" title="Built-in positions and the default 5m / 1m / 10s charts">Reset layout</button>
            </div>
            <div style="height:10px;"></div>
            <div class="setHint">
              Layout auto-saves to <code>Configs/layout.json</code>. “Save As…” writes an additional JSON file under <code>Configs/</code>.
              Windows that end up off-screen (e.g. a layout saved on a bigger monitor) are pulled back into view on load and when the browser is resized.
              Double-click a title bar to maximize; “–” minimizes.
            </div>
          </div>
        </div>
        <div class="setPane" id="set-pane-about" style="display:none;">
          <div class="setSection">
            <div style="color:var(--muted); font-size:12px; font-weight:900;">About</div>
            <div style="height:8px;"></div>
            <table class="posTable" id="aboutInfo"></table>
          </div>
          <div style="height:10px;"></div>
          <div class="setSection">
            <div style="color:var(--muted); font-size:12px; font-weight:900;">Hotkey cheat sheet</div>
            <div style="height:8px;"></div>
            <table class="posTable" id="aboutKeys"></table>
          </div>
        </div>
      </div>
    </div>
  `;
}

function initSettingsWindow(){
  const setTabTo = (tab)=>{
    settingsTab = tab;
    document.querySelectorAll('.setTab').forEach(b=>{
      const t = b.getAttribute('data-tab');
      b.classList.toggle('on', t === settingsTab);
    });
    const panes = ['hotkeys','trading','layout','about'];
    for (const p of panes){
      const el = document.getElementById(`set-pane-${p}`);
      if (el) el.style.display = (p === settingsTab) ? 'block' : 'none';
    }
    if (settingsTab === 'about') renderAbout();
  };
  document.querySelectorAll('.setTab').forEach(b=>{
    b.addEventListener('click', (e)=>{
      e.preventDefault();
      setTabTo(b.getAttribute('data-tab') || 'hotkeys');
    });
  });
  setTabTo(settingsTab);
  initHotkeysWindow();
  try {
    if (!simSettings) simSettings = loadSimSettings();
    const cb = document.getElementById('set-allow-shorting');
    if (cb) cb.checked = !!simSettings.allowShorting;
    cb?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      simSettings.allowShorting = !!cb.checked;
      saveSimSettings();
      if (!simSettings.allowShorting) {
        // If disabling, cancel any currently-open sell orders that would go net short if filled.
        let cancelled = 0;
        for (const o of orders.values()){
          if (!o) continue;
          if (o.status !== 'open' && o.status !== 'partial') continue;
          if (String(o.side).toUpperCase() !== 'SELL') continue;
          const rem = _orderRemaining(o);
          if (_wouldGoShort(o.symbol, 'SELL', rem, { countWorking: false })) { cancelOrder(o.id); cancelled += 1; }
        }
        if (cancelled) setStatus(`Shorting disabled; cancelled ${cancelled} open SELL orders that could short`);
        else setStatus('Shorting disabled');
      } else {
        setStatus('Shorting enabled');
      }
    });

    // Buying power controls
    const bpOn = document.getElementById('set-bp-enabled');
    const bpEl = document.getElementById('set-bp');
    if (bpOn) bpOn.checked = !!simSettings.buyingPowerEnabled;
    if (bpEl) bpEl.value = String(Number.isFinite(Number(simSettings.buyingPower)) ? Number(simSettings.buyingPower) : 1800);
    const syncBpUi = ()=>{
      const on = !!bpOn?.checked;
      if (bpEl) bpEl.disabled = !on;
      bpEl?.classList?.toggle?.('entryDisabled', !on);
    };
    syncBpUi();
    bpOn?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      simSettings.buyingPowerEnabled = !!bpOn.checked;
      saveSimSettings();
      syncBpUi();
      setStatus(simSettings.buyingPowerEnabled ? 'Buying power limit enabled' : 'Buying power limit disabled');
    });
    bpEl?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      const v = Number(bpEl.value);
      simSettings.buyingPower = (Number.isFinite(v) && v >= 0) ? v : 1800;
      bpEl.value = String(simSettings.buyingPower);
      saveSimSettings();
      setStatus(`Buying power set to $${Number(simSettings.buyingPower).toFixed(0)}`);
    });

    // Execution realism: latency
    const latOn = document.getElementById('set-latency-enabled');
    const latEl = document.getElementById('set-latency-ms');
    if (latOn) latOn.checked = !!simSettings.latencyEnabled;
    if (latEl) latEl.value = String(Number.isFinite(Number(simSettings.latencyMs)) ? Number(simSettings.latencyMs) : 150);
    const syncLatUi = ()=>{
      const on = !!latOn?.checked;
      if (latEl) latEl.disabled = !on;
      latEl?.classList?.toggle?.('entryDisabled', !on);
    };
    syncLatUi();
    latOn?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      simSettings.latencyEnabled = !!latOn.checked;
      saveSimSettings();
      syncLatUi();
      setStatus(simSettings.latencyEnabled ? 'Order latency enabled' : 'Order latency disabled');
    });
    latEl?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      const v = Number(latEl.value);
      simSettings.latencyMs = (Number.isFinite(v) && v >= 0) ? v : 150;
      latEl.value = String(simSettings.latencyMs);
      saveSimSettings();
      setStatus(`Order latency set to ${Number(simSettings.latencyMs).toFixed(0)}ms`);
    });

    // Execution realism: slippage
    const slipOn = document.getElementById('set-slippage-enabled');
    const slipEl = document.getElementById('set-slippage-ticks');
    if (slipOn) slipOn.checked = !!simSettings.slippageEnabled;
    if (slipEl) slipEl.value = String(Number.isFinite(Number(simSettings.slippageTicks)) ? Number(simSettings.slippageTicks) : 1);
    const syncSlipUi = ()=>{
      const on = !!slipOn?.checked;
      if (slipEl) slipEl.disabled = !on;
      slipEl?.classList?.toggle?.('entryDisabled', !on);
    };
    syncSlipUi();
    slipOn?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      simSettings.slippageEnabled = !!slipOn.checked;
      saveSimSettings();
      syncSlipUi();
      setStatus(simSettings.slippageEnabled ? 'Size-based slippage enabled' : 'Size-based slippage disabled');
    });
    slipEl?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      const v = Number(slipEl.value);
      simSettings.slippageTicks = (Number.isFinite(v) && v >= 0) ? v : 1;
      slipEl.value = String(simSettings.slippageTicks);
      saveSimSettings();
      setStatus(`Base slippage set to ${Number(simSettings.slippageTicks)} tick(s)`);
    });

    // Risk rails: daily max loss lockout
    const mlOn = document.getElementById('set-maxloss-enabled');
    const mlEl = document.getElementById('set-maxloss');
    if (mlOn) mlOn.checked = !!simSettings.maxDailyLossEnabled;
    if (mlEl) mlEl.value = String(Number.isFinite(Number(simSettings.maxDailyLoss)) ? Number(simSettings.maxDailyLoss) : 100);
    const syncMlUi = ()=>{
      const on = !!mlOn?.checked;
      if (mlEl) mlEl.disabled = !on;
      mlEl?.classList?.toggle?.('entryDisabled', !on);
    };
    syncMlUi();
    mlOn?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      simSettings.maxDailyLossEnabled = !!mlOn.checked;
      saveSimSettings();
      syncMlUi();
      setStatus(simSettings.maxDailyLossEnabled ? 'Daily max loss lockout enabled' : 'Daily max loss lockout disabled');
    });
    mlEl?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      const v = Number(mlEl.value);
      simSettings.maxDailyLoss = (Number.isFinite(v) && v > 0) ? v : 100;
      mlEl.value = String(simSettings.maxDailyLoss);
      saveSimSettings();
      setStatus(`Daily max loss set to $${Number(simSettings.maxDailyLoss).toFixed(0)}`);
    });

    // Hide open P&L
    const hp = document.getElementById('set-hide-pnl');
    if (hp) hp.checked = !!simSettings.hidePnl;
    hp?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      simSettings.hidePnl = !!hp.checked;
      saveSimSettings();
      renderPositions();
      renderHistory();
      try { renderPracticeWindow(); } catch {}
      setStatus(simSettings.hidePnl ? 'Open P&L hidden' : 'Open P&L visible');
    });

    const fs = document.getElementById('set-fill-sound');
    if (fs) fs.checked = !!simSettings.fillSound;
    fs?.addEventListener('change', ()=>{
      if (!simSettings) simSettings = loadSimSettings();
      simSettings.fillSound = !!fs.checked;
      saveSimSettings();
      if (fs.checked) _fillBeep('BUY');
    });
  } catch {}
  document.querySelectorAll('[data-layout]').forEach(b=> b.addEventListener('click', (e)=>{
    e.preventDefault();
    runLayoutAction(b.getAttribute('data-layout'));
  }));
  document.getElementById('layoutSaveAs')?.addEventListener('click', async (e)=>{
    e.preventDefault();
    try {
      await saveConfigAs('layout', captureLayout(), 'layout.custom.json');
    } catch (err) {
      setErr(String(err?.message ?? err));
    }
  });
}

function runLayoutAction(kind){
  if (kind === 'tile') return tileWindows();
  if (kind === 'reset') return resetLayout();
  return applyLayoutPreset(kind);
}

function renderAbout(){
  const info = $('aboutInfo'), keys = $('aboutKeys');
  const ai = (typeof APP_INFO !== 'undefined' && APP_INFO) ? APP_INFO : {};
  const row = (k, v)=> `<tr><td style="color:var(--muted)">${_escHtml(k)}</td><td style="white-space:normal">${_escHtml(v ?? '—')}</td></tr>`;
  if (info) info.innerHTML = [
    row('Build', ai.build),
    row('Data folder', ai.data_dir),
    row('Configs folder', ai.configs_dir),
    row('Bot runs folder', ai.botruns_dir),
    row('Chart engine', `Lightweight Charts ${window.LightweightCharts?.version?.() ?? ''}`.trim()),
  ].join('');
  if (!keys) return;
  if (!hk) hk = loadHotkeys();
  const rows = [];
  for (const ctx of HK_CONTEXTS){
    for (const [chord, b] of Object.entries(hk?.[ctx] || {}).sort((a,b)=> a[0].localeCompare(b[0]))){
      rows.push(`<tr><td><span class="hkBadge">${_escHtml(chord)}</span></td><td>${_escHtml(_cmdLabel(b?.cmd))}</td><td style="color:var(--muted)">${_escHtml(ctx.toUpperCase())}</td></tr>`);
    }
  }
  keys.innerHTML = `<thead><tr><th>Key</th><th>Action</th><th>Context</th></tr></thead><tbody>${rows.join('') || '<tr><td colspan="3">No hotkeys bound.</td></tr>'}</tbody>`;
}

// ---------------- Commands window (DAS-like scripting) ----------------
function makeCommandsHtml(){
  return `
    <div class="cmdWrap">
      <div class="cmdLeft">
        <div class="cmdBtns">
          <button class="wbtn" id="cmdNew">New</button>
          <button class="wbtn" id="cmdCopy">Copy</button>
          <button class="wbtn" id="cmdDel">Delete</button>
          <button class="wbtn" id="cmdSave">Save</button>
        </div>
        <div class="cmdList" id="cmdList"></div>
        <div class="entryHint">Bind in Settings → Hotkeys.</div>
      </div>
      <div class="cmdRight">
        <div class="cmdRow">
          <label class="hint cmdNameLbl">
            Name <input id="cmdName" placeholder="My DAS Command"/>
          </label>
          <span class="badge" id="cmdId" hidden>(no selection)</span>
        </div>
        <textarea class="cmdTa" id="cmdScript" spellcheck="false" placeholder="lmtprice = ask - .10; shares = 5000 / lmtprice; BUY;"></textarea>
        <div class="cmdBtns">
          <button class="wbtn" id="cmdCheck">Check</button>
          <button class="wbtn primary" id="cmdRun">Run</button>
          <span class="entryHint" id="cmdMsg"></span>
        </div>
        <div class="entryHint cmdFooter">
          Vars: <span class="badge">ask</span> <span class="badge">bid</span> <span class="badge">shares</span> <span class="badge">ticker</span> <span class="badge">BuyPower</span>
          <span class="badge">position</span> <span class="badge">lmtprice</span> <span class="badge">stopprice</span> <span class="badge">costbasis</span>
          &nbsp; Commands: <span class="badge">BUY</span> <span class="badge">SELL</span> <span class="badge">CancelAll</span>
        </div>
      </div>
    </div>
  `;
}

function _cmdById(id){
  return (cmdState?.commands || []).find(x=>String(x?.id||'')===String(id||'')) || null;
}

function renderCommands(){
  const list = document.getElementById('cmdList');
  if (!list) return;
  const arr = cmdState?.commands || [];
  if (!cmdSelectedId && arr.length) cmdSelectedId = String(arr[0].id);
  const rows = [];
  for (const c of arr){
    const id = String(c.id||'');
    const name = String(c.name||id);
    const on = (id === cmdSelectedId);
    // Command names and ids are user-authored and persist to Configs/commands.json, so an
    // unescaped value here is stored XSS that reloads for every tab.
    const script = String(c.script || '').replace(/\s+/g, ' ').trim();
    rows.push(`<div class="cmdItem ${on?'on':''}" data-id="${_escHtml(id)}" title="das:${_escHtml(id)}">
      <div class="cmdName">${_escHtml(name)}</div>
      <div class="cmdSub">${_escHtml(script.length > 44 ? script.slice(0, 43) + '…' : script)}</div>
    </div>`);
  }
  list.innerHTML = rows.join('') || `<div class="cmdItem"><div class="cmdSub">No commands yet. Click “New”.</div></div>`;
  list.querySelectorAll('.cmdItem[data-id]').forEach(el=>{
    el.addEventListener('click', (e)=>{
      e.preventDefault();
      cmdSelectedId = el.getAttribute('data-id');
      _loadCmdToEditor();
      renderCommands();
    });
  });
}

function _loadCmdToEditor(){
  const c = _cmdById(cmdSelectedId);
  const nameEl = document.getElementById('cmdName');
  const idEl = document.getElementById('cmdId');
  const scEl = document.getElementById('cmdScript');
  const msgEl = document.getElementById('cmdMsg');
  if (msgEl) msgEl.textContent = '';
  if (!c){
    if (nameEl) nameEl.value = '';
    if (idEl) idEl.textContent = '(no selection)';
    if (scEl) scEl.value = '';
    return;
  }
  if (nameEl) { nameEl.value = String(c.name||''); nameEl.title = `Command id: das:${String(c.id||'')}`; }
  if (idEl) idEl.textContent = `das:${String(c.id||'')}`;
  if (scEl) scEl.value = String(c.script||'');
}

function _saveEditorToCmd(){
  const c = _cmdById(cmdSelectedId);
  if (!c) return;
  const nameEl = document.getElementById('cmdName');
  const scEl = document.getElementById('cmdScript');
  const nm = String(nameEl?.value || '').trim();
  if (nm) c.name = nm;
  c.script = String(scEl?.value || '');
}

function initCommandsWindow(){
  // cmdState is already initialized; just ensure shape.
  cmdState = _normalizeCmdState(cmdState);
  const msgEl = document.getElementById('cmdMsg');
  const nameEl = document.getElementById('cmdName');
  const scEl = document.getElementById('cmdScript');

  const touch = ()=>{
    try { _saveEditorToCmd(); } catch {}
    try { saveCommands(); } catch {}
    try { renderCommands(); } catch {}
  };
  nameEl?.addEventListener('input', touch);
  scEl?.addEventListener('input', touch);

  document.getElementById('cmdNew')?.addEventListener('click', (e)=>{
    e.preventDefault();
    const id = _newCmdId();
    const c = { id, name: `Command ${ (cmdState.commands.length + 1) }`, script: '' };
    cmdState.commands.push(c);
    cmdSelectedId = id;
    saveCommands();
    renderCommands();
    _loadCmdToEditor();
  });

  document.getElementById('cmdCopy')?.addEventListener('click', (e)=>{
    e.preventDefault();
    const src = _cmdById(cmdSelectedId);
    if (!src) return;
    const id = _newCmdId();
    const nm = String(src.name || 'Command').trim() || 'Command';
    const c = { id, name: `Copy of ${nm}`, script: String(src.script || '') };
    // insert next to the source command for convenience
    const arr = cmdState.commands || [];
    const idx = arr.findIndex(x=>String(x?.id||'') === String(src.id||''));
    if (idx >= 0) arr.splice(idx+1, 0, c);
    else arr.push(c);
    cmdState.commands = arr;
    cmdSelectedId = id;
    saveCommands();
    renderCommands();
    _loadCmdToEditor();
    if (msgEl) msgEl.textContent = 'Copied.';
  });

  document.getElementById('cmdDel')?.addEventListener('click', (e)=>{
    e.preventDefault();
    if (!cmdSelectedId) return;
    cmdState.commands = (cmdState.commands || []).filter(x=>String(x.id||'') !== String(cmdSelectedId||''));
    cmdSelectedId = cmdState.commands[0]?.id || null;
    saveCommands();
    renderCommands();
    _loadCmdToEditor();
  });

  document.getElementById('cmdSave')?.addEventListener('click', (e)=>{
    e.preventDefault();
    touch();
    if (msgEl) msgEl.textContent = 'Saved.';
  });

  document.getElementById('cmdCheck')?.addEventListener('click', async (e)=>{
    e.preventDefault();
    const c = _cmdById(cmdSelectedId);
    if (!c) return;
    const res = await validateDasScriptRemote(String(c.script||''));
    if (res?.ok) { if (msgEl) msgEl.textContent = 'OK'; }
    else {
      const er = (res?.errors && res.errors[0]) ? res.errors[0] : {message:'Invalid', line:1, col:1};
      if (msgEl) msgEl.textContent = `Error @ ${er.line}:${er.col} — ${er.message}`;
    }
  });

  document.getElementById('cmdRun')?.addEventListener('click', async (e)=>{
    e.preventDefault();
    const c = _cmdById(cmdSelectedId);
    if (!c) return;
    const res = await validateDasScriptRemote(String(c.script||''));
    if (!res?.ok) {
      const er = (res?.errors && res.errors[0]) ? res.errors[0] : {message:'Invalid', line:1, col:1};
      if (msgEl) msgEl.textContent = `Error @ ${er.line}:${er.col} — ${er.message}`;
      return;
    }
    if (msgEl) msgEl.textContent = '';
    try { runDasScript(String(c.script||''), { name: String(c.name||''), id: String(c.id||'') }); }
    catch (err) { if (msgEl) msgEl.textContent = `Run failed: ${err?.message ?? err}`; }
  });

  renderCommands();
  _loadCmdToEditor();
}

function loadPosCols(){
  try {
    const raw = localStorage.getItem(POS_COLS_KEY);
    const parsed = raw ? JSON.parse(raw) : null;
    const allowed = new Set(POS_COLS_ALL.map(x=>x.key));
    if (Array.isArray(parsed)) {
      // migration: old key 'pl' -> 'open_pl'
      const mapped = parsed.map(k=> (k === 'pl' ? 'open_pl' : k));
      const clean = mapped.filter(k=>allowed.has(k));
      if (clean.length) return clean;
    }
  } catch {}
  return POS_COLS_ALL.map(x=>x.key);
}
function savePosCols(cols){
  try { localStorage.setItem(POS_COLS_KEY, JSON.stringify(cols)); } catch {}
}

function makePositionsHtml(){
  const checks = POS_COLS_ALL.map(c=>{
    return `<label><input type="checkbox" class="posColCb" data-col="${c.key}"/> ${c.label}</label>`;
  }).join('');
  return `
    <div class="posWrap">
      <div class="posTop">
        <div style="flex:1;"></div>
        <button class="posGear" id="pos-gear" title="Columns">⚙</button>
      </div>
      <div class="posPanel" id="pos-panel">
        <div class="row" style="margin-bottom:8px;">
          <div style="color:var(--muted); font-size:12px; font-weight:800;">Columns</div>
          <div style="flex:1;"></div>
          <button class="wbtn" id="pos-cols-all" style="padding:4px 8px;">All</button>
          <button class="wbtn" id="pos-cols-none" style="padding:4px 8px;">None</button>
          <button class="wbtn" id="pos-cols-reset" style="padding:4px 8px;">Reset</button>
        </div>
        <div class="row" id="pos-cols">
          ${checks}
        </div>
        <div style="height:8px;"></div>
        <div class="entryHint">UI-only for now. Column visibility is saved locally.</div>
      </div>
      <div style="flex:1 1 auto; min-height:0; overflow:auto;">
        <table class="posTable">
          <thead><tr id="pos-head"></tr></thead>
          <tbody id="pos-body"></tbody>
        </table>
        <div class="posEmpty" id="pos-empty" style="display:none;">No positions yet.</div>
      </div>
    </div>
  `;
}

function _posMarkPxForSymbol(symbol){
  // Until we have per-symbol book, just use last trade (if it matches) else current book mid/last.
  const sym = String(symbol || '').toUpperCase();
  const curSym = String($('symbol')?.value?.trim?.() ?? '').toUpperCase();
  if (sym && curSym && sym !== curSym) return null;
  const lastPx = Number(lastTrade?.price);
  if (Number.isFinite(lastPx)) return lastPx;
  const b = Number(currentBook?.bids?.[0]?.[0]);
  const a = Number(currentBook?.asks?.[0]?.[0]);
  if (Number.isFinite(b) && Number.isFinite(a)) return (b+a)/2;
  if (Number.isFinite(b)) return b;
  if (Number.isFinite(a)) return a;
  return null;
}

function renderPositions(){
  const head = $('pos-head');
  const body = $('pos-body');
  const empty = $('pos-empty');
  if (!head || !body || !empty) return;

  // header
  const cols = Array.isArray(posCols) && posCols.length ? posCols : POS_COLS_ALL.map(x=>x.key);
  const colMeta = new Map(POS_COLS_ALL.map(x=>[x.key, x]));
  head.innerHTML = cols.map(k=>`<th>${colMeta.get(k)?.label ?? k}</th>`).join('');

  // rows: show if non-zero shares OR realized P/L exists for the day
  const rows = [];
  for (const [symbol, p] of positions.entries()){
    const sh = Number(p?.shares ?? 0);
    const realized = Number(p?.realized ?? 0);
    const hasReal = Number.isFinite(realized) && Math.abs(realized) > 1e-9;
    if (!Number.isFinite(sh)) continue;
    if (sh === 0 && !hasReal) continue;
    const cost = (p?.avgCost == null) ? null : Number(p.avgCost);
    const lastPx = _posMarkPxForSymbol(symbol);
    const openPl = (Number.isFinite(lastPx) && Number.isFinite(cost) && sh !== 0) ? ((lastPx - cost) * sh) : 0;
    const totalPl = (Number.isFinite(realized) ? realized : 0) + (Number.isFinite(openPl) ? openPl : 0);
    const plps = (Number.isFinite(lastPx) && Number.isFinite(cost) && sh !== 0)
      ? ((lastPx - cost) * (sh >= 0 ? 1 : -1))
      : null;

    // "Hide P&L" drill: keep shares/cost/last so the position is manageable, but mask the
    // running dollar amounts that pull eyes off the chart.
    const pnlHidden = (typeof _hidePnl === 'function') && _hidePnl();
    const cell = (k)=>{
      // The symbol comes from a free-text input, so it must be escaped before reaching innerHTML.
      if (k === 'ticker') return _escHtml(symbol);
      if (k === 'shares') return String(sh);
      if (k === 'cost') return (cost == null || !Number.isFinite(cost)) ? '' : cost.toFixed(4);
      if (k === 'last') return (lastPx == null || !Number.isFinite(lastPx)) ? '' : lastPx.toFixed(4);
      if (pnlHidden && (k === 'plps' || k === 'open_pl' || k === 'total_pl')) {
        return `<span style="color:var(--muted);">•••</span>`;
      }
      if (k === 'plps') {
        if (plps == null || !Number.isFinite(plps)) return '';
        const cls = plps >= 0 ? 'posUp' : 'posDn';
        return `<span class="${cls}">${plps.toFixed(4)}</span>`;
      }
      if (k === 'open_pl') {
        if (!Number.isFinite(openPl)) return '';
        const cls = openPl >= 0 ? 'posUp' : 'posDn';
        return `<span class="${cls}">${Number(openPl).toFixed(2)}</span>`;
      }
      if (k === 'total_pl') {
        if (!Number.isFinite(totalPl)) return '';
        const cls = totalPl >= 0 ? 'posUp' : 'posDn';
        return `<span class="${cls}">${Number(totalPl).toFixed(2)}</span>`;
      }
      return '';
    };
    rows.push(`<tr>${cols.map(k=>`<td>${cell(k)}</td>`).join('')}</tr>`);
  }
  body.innerHTML = rows.join('');
  empty.style.display = rows.length ? 'none' : 'block';
}

function initPositionsWindow(){
  posCols = loadPosCols();

  const panel = $('pos-panel');
  const gear = $('pos-gear');
  const cbs = Array.from(document.querySelectorAll('.posColCb'));

  const setCbs = (cols)=>{
    const set = new Set(cols);
    for (const cb of cbs){
      const k = cb.getAttribute('data-col');
      cb.checked = set.has(k);
    }
  };

  const applyCols = (cols)=>{
    const allowed = new Set(POS_COLS_ALL.map(x=>x.key));
    const clean = cols.filter(k=>allowed.has(k));
    posCols = clean.length ? clean : [];
    savePosCols(posCols);
    setCbs(posCols);
    renderPositions();
  };

  gear?.addEventListener('click', ()=>{
    const on = panel?.style?.display === 'block';
    if (panel) panel.style.display = on ? 'none' : 'block';
  });

  // initialize checkbox UI to saved cols
  setCbs(posCols);

  cbs.forEach(cb=>{
    cb.addEventListener('change', ()=>{
      const next = cbs.filter(x=>x.checked).map(x=>x.getAttribute('data-col')).filter(Boolean);
      applyCols(next);
    });
  });

  $('pos-cols-all')?.addEventListener('click', (e)=>{ e.preventDefault(); applyCols(POS_COLS_ALL.map(x=>x.key)); });
  $('pos-cols-none')?.addEventListener('click', (e)=>{ e.preventDefault(); applyCols([]); });
  $('pos-cols-reset')?.addEventListener('click', (e)=>{ e.preventDefault(); applyCols(POS_COLS_ALL.map(x=>x.key)); });

  renderPositions();
}

// ---------------- Bot run window ----------------
function makeBotHtml(){
  return `
    <div style="display:flex; flex-direction:column; gap:8px; height:100%; min-height:0;">
      <div style="display:flex; align-items:center; gap:10px; flex-wrap:wrap;">
        <select id="bot-run" class="num" style="min-width:230px; max-width:100%;" aria-label="Bot run">
          <option value="">(no bot run)</option>
        </select>
        <label style="display:flex; align-items:center; gap:5px; font-size:12px;">
          <input type="checkbox" id="bot-show-fills" checked/> entries &amp; exits
        </label>
        <label style="display:flex; align-items:center; gap:5px; font-size:12px;"
               title="Every structure the detectors found and the gates refused">
          <input type="checkbox" id="bot-show-rejects"/> rejected setups
        </label>
        <button class="wbtn" id="bot-reload" title="Re-scan exported runs">Reload</button>
      </div>
      <div id="bot-run-detail" style="color:var(--muted); font-size:11px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis;"></div>
      <div id="bot-summary" style="color:var(--muted); font-size:12px;">
        Export a backtest with <code>python -m rcbot export</code>, then pick it above.
      </div>
      <div style="border:1px solid rgba(34,48,69,0.9); border-radius:5px; padding:8px;
                  display:grid; grid-template-columns:auto auto auto 1fr auto auto; gap:7px;
                  align-items:center;">
        <select id="bot-review-mode" class="num" title="Choose the run-wide review queue">
          <option value="trade">Trades</option>
          <option value="near_miss">Near misses</option>
        </select>
        <button class="wbtn" id="bot-review-prev" title="Previous review item">Previous</button>
        <button class="wbtn" id="bot-review-next" title="Next review item">Next</button>
        <span id="bot-review-counter" style="font-size:12px; color:var(--muted);">0 of 0</span>
        <button class="wbtn" id="bot-review-before" title="Load one minute before the setup">Before</button>
        <button class="wbtn" id="bot-review-after" title="Load after the trade or near miss">After</button>
        <div id="bot-review-detail" style="grid-column:1 / -1; font-size:12px; line-height:1.45;
                                          color:var(--muted);">
          Pick a bot run to start reviewing.
        </div>
        <textarea id="bot-review-note" rows="3" disabled
                  placeholder="Human review: what was good, bad, late, avoidable, or worth changing?"
                  style="grid-column:1 / -2; width:100%; resize:vertical; box-sizing:border-box;
                         background:var(--panel2); color:var(--text); border:1px solid var(--border);
                         border-radius:4px; padding:7px;"></textarea>
        <button class="wbtn" id="bot-review-save" disabled>Save</button>
        <span id="bot-review-status" style="grid-column:1 / -1; min-height:14px;
                                            font-size:11px; color:var(--muted);"></span>
      </div>
      <div style="flex:1 1 auto; min-height:0; overflow:auto;">
        <table class="posTable">
          <thead>
            <tr>
              <th>Time (ET)</th>
              <th>What</th>
              <th>Detector</th>
              <th>Grade</th>
              <th>Size</th>
              <th>Entry</th>
              <th>Stop</th>
              <th>Exit</th>
              <th>R</th>
              <th>P&amp;L</th>
              <th>Blocked by</th>
            </tr>
          </thead>
          <tbody id="bot-body"></tbody>
        </table>
        <div class="posEmpty" id="bot-empty" style="display:none;">
          Nothing from the bot on this session.
        </div>
      </div>
    </div>
  `;
}

/** Trades first, then rejected setups: the trades are few and the rejects are the long tail. */
function renderBotWindow(){
  const body = $('bot-body');
  const empty = $('bot-empty');
  const summary = $('bot-summary');
  if (!body || !empty) return;
  renderBotReviewPanel();

  if (!botRun){
    body.innerHTML = '';
    empty.style.display = 'none';
    if (summary) summary.textContent =
      'Export a backtest with `python -m rcbot export`, then pick it above.';
    return;
  }

  const trades = botSession?.trades || [];
  const cands = botSession?.candidates || [];
  const rejects = cands.filter(c => c.outcome !== 'emitted');
  const pnl = trades.reduce((a, t) => a + (Number(t.pnl) || 0), 0);

  if (summary){
    summary.innerHTML = botSession?.present
      ? `${trades.length} trade(s), P&amp;L <span class="${pnl >= 0 ? 'posUp' : 'posDn'}">${pnl.toFixed(2)}</span>`
        + ` &middot; ${cands.length} structures found, ${rejects.length} refused by the gates`
        + ` &middot; <span style="opacity:0.75;">click a row to rewind there</span>`
      : 'This run has nothing for this symbol and day.';
  }

  const rows = [];
  const byId = new Map(cands.map(c => [c.candidate_id, c]));

  if (botShowFills){
    for (const t of trades){
      const c = byId.get(t.candidate_id);
      const r = Number(t.realized_r);
      const p = Number(t.pnl) || 0;
      const sh = Number(t.shares);
      // Completed trades show where they actually got out; target_px is only the plan.
      const exit = Number(t.exit_px ?? t.target_px);
      rows.push(`
        <tr class="botRow" data-ts="${c ? String(c.ts_ns) : ''}"
            data-candidate-id="${_escHtml(t.candidate_id || '')}">
          <td>${c ? nsToEtHms(c.ts_ns) : ''}</td>
          <td><span class="posUp">TRADE</span> ${_escHtml(t.reason || '')}</td>
          <td>${_escHtml(t.detector || '')}</td>
          <td>${_escHtml(t.grade || '')}</td>
          <td>${Number.isFinite(sh) ? String(Math.trunc(sh)) : ''}</td>
          <td>${Number(t.trigger_px).toFixed(2)}</td>
          <td>${Number(t.stop_px).toFixed(2)}</td>
          <td>${Number.isFinite(exit) ? exit.toFixed(2) : ''}</td>
          <td>${Number.isFinite(r) ? r.toFixed(2) : ''}</td>
          <td><span class="${p >= 0 ? 'posUp' : 'posDn'}">${p.toFixed(2)}</span></td>
          <td></td>
        </tr>
      `);
    }
  }

  if (botShowRejects){
    for (const c of rejects){
      const factors = _botCandidateFactors(c);
      const nearMiss = c.near_miss === true || (
        factors.length >= 1 && factors.length <= 2
        && !trades.some(t => t.candidate_id === c.candidate_id)
      );
      rows.push(`
        <tr class="botRow" data-ts="${String(c.ts_ns)}"
            data-candidate-id="${_escHtml(c.candidate_id || '')}" style="opacity:0.72;">
          <td>${nsToEtHms(c.ts_ns)}</td>
          <td>${nearMiss ? '<span style="color:var(--warn);">NEAR MISS</span>' : 'refused'}</td>
          <td>${_escHtml(c.detector || '')}</td>
          <td>${_escHtml(c.grade || '')}</td>
          <td></td>
          <td>${Number(c.trigger_px).toFixed(2)}</td>
          <td>${Number(c.stop_px).toFixed(2)}</td>
          <td>${Number(c.target_px).toFixed(2)}</td>
          <td></td>
          <td></td>
          <td style="color:var(--muted);">${_escHtml((factors.length ? factors : c.failed_gates || []).join(', '))}</td>
        </tr>
      `);
    }
  }

  body.innerHTML = rows.join('');
  empty.style.display = rows.length ? 'none' : '';
}

/**
 * Reloads the session a minute before the structure so it can be watched forming, rather
 * than dropping the playhead on the trigger where the setup is already over.
 */
function botSeekTo(tsNs){
  const ns = Number(tsNs);
  if (!Number.isFinite(ns) || ns <= 0) return;
  const tsEl = $('ts');
  if (!tsEl) return;
  tsEl.value = nsToEt(ns - 60e9);  // nsToEt yields "YYYY-MM-DD HH:MM:SS", what /api/snapshot wants
  stopStream();
  isPaused = true;
  _syncPlayBtn();
  try { loadSnapshot(); } catch (e) { console.warn('bot seek failed', e); }
}

let botRunsById = new Map();

/**
 * Splits a run title ("2026-08-14 16:10 · name · 96 sessions · range · param=… · param=…") into a
 * short dropdown label (when + name + result) and the remaining detail for the line below it.
 */
function _botRunLabel(r){
  const parts = String(r?.title || r?.run_id || '').split(' · ').map(x=>x.trim()).filter(Boolean);
  const head = parts.slice(0, 2).join(' · ') || String(r?.run_id || '');
  const pnl = Number(r?.pnl);
  const res = `${Number(r?.trades) || 0} trades, ${Number.isFinite(pnl) ? (pnl >= 0 ? '+' : '') + pnl.toFixed(2) : '—'}`;
  return {
    short: `${head} — ${res}${r?.stressed ? ' [stressed]' : ''}`,
    detail: parts.slice(2).join(' · '),
  };
}

function _renderBotRunDetail(){
  const el = $('bot-run-detail');
  if (!el) return;
  const r = botRunsById.get($('bot-run')?.value || '');
  el.textContent = r ? (_botRunLabel(r).detail || r.run_id) : '';
  el.title = r ? String(r.title || r.run_id) : '';
}

async function initBotWindow(){
  const sel = $('bot-run');
  const reload = $('bot-reload');
  const fills = $('bot-show-fills');
  const rejects = $('bot-show-rejects');
  const reviewMode = $('bot-review-mode');
  const reviewNote = $('bot-review-note');

  async function scan(){
    if (!sel) return;
    try {
      const resp = await fetch('/api/botruns');
      const data = await resp.json();
      const runs = data.runs || [];
      const keep = sel.value;
      botRunsById = new Map(runs.map(r => [r.run_id, r]));
      sel.innerHTML = `<option value="">(no bot run)</option>` + runs.map(r => {
        const { short } = _botRunLabel(r);
        return `<option value="${_escHtml(r.run_id)}" title="${_escHtml(r.title || r.run_id)}">${_escHtml(short)}</option>`;
      }).join('');
      if (keep && runs.some(r => r.run_id === keep)) sel.value = keep;
      _renderBotRunDetail();
      if (!runs.length) setStatus('No exported bot runs found (run: python -m rcbot export)');
    } catch (e) {
      console.warn('botruns scan failed', e);
    }
  }

  sel?.addEventListener('change', async () => {
    _renderBotRunDetail();
    if (!(await saveBotReview())){
      sel.value = botRun || '';
      return;
    }
    botRun = sel.value || null;
    await loadBotReviewQueue();
    const item = _botReviewCurrent();
    if (item) await openBotReviewItem(item, 'before');
    else await loadBotSession();
  });
  reload?.addEventListener('click', (e) => { e.preventDefault(); scan(); });
  // Both toggles govern the chart and the table together; a session has ~100 rejected
  // structures and hiding them in one place but not the other is just confusing.
  fills?.addEventListener('change', () => {
    botShowFills = !!fills.checked;
    refreshBotMarkers();
    renderBotWindow();
  });
  rejects?.addEventListener('change', () => {
    botShowRejects = !!rejects.checked;
    refreshBotMarkers();
    renderBotWindow();
  });

  reviewMode?.addEventListener('change', async () => {
    const requested = reviewMode.value === 'near_miss' ? 'near_miss' : 'trade';
    if (!(await saveBotReview())){
      reviewMode.value = botReviewMode;
      return;
    }
    botReviewMode = requested;
    botReviewIndex = 0;
    botReviewDirty = false;
    renderBotReviewPanel();
    const item = _botReviewCurrent();
    if (item) await openBotReviewItem(item, 'before');
  });
  reviewNote?.addEventListener('input', () => {
    botReviewDirty = true;
    const status = $('bot-review-status');
    if (status) status.textContent = 'Unsaved';
    renderBotReviewPanel();
  });
  $('bot-review-save')?.addEventListener('click', async (e) => {
    e.preventDefault();
    await saveBotReview();
  });
  $('bot-review-prev')?.addEventListener('click', async (e) => {
    e.preventDefault();
    await navigateBotReview(-1);
  });
  $('bot-review-next')?.addEventListener('click', async (e) => {
    e.preventDefault();
    await navigateBotReview(1);
  });
  $('bot-review-before')?.addEventListener('click', async (e) => {
    e.preventDefault();
    if (await saveBotReview()) await openBotReviewItem(_botReviewCurrent(), 'before');
  });
  $('bot-review-after')?.addEventListener('click', async (e) => {
    e.preventDefault();
    if (await saveBotReview()) await openBotReviewItem(_botReviewCurrent(), 'after');
  });

  $('bot-body')?.addEventListener('click', async (e) => {
    const tr = e.target?.closest?.('tr.botRow');
    if (!tr) return;
    const selected = tr.dataset.candidateId
      ? await selectBotReviewCandidate(tr.dataset.candidateId, true)
      : false;
    if (!selected && tr.dataset.ts) botSeekTo(tr.dataset.ts);
  });

  await scan();
  renderBotWindow();
}

// ---------------- Trading History (fills) ----------------
function makeHistoryHtml(){
  return `
    <div style="display:flex; flex-direction:column; gap:10px; height:100%; min-height:0;">
      <div style="display:flex; align-items:center; justify-content:space-between; gap:10px;">
        <div style="color:var(--muted); font-size:12px; font-weight:800;">Trading History</div>
        <button class="wbtn" id="hist-clear" title="Clear (local session)">Clear</button>
      </div>
      <div style="flex:1 1 auto; min-height:0; overflow:auto;">
        <table class="posTable">
          <thead>
            <tr>
              <th>Time (ET)</th>
              <th>Ticker</th>
              <th>Side</th>
              <th>Qty</th>
              <th>Price</th>
              <th>Type</th>
              <th>Order ID</th>
              <th>Realized</th>
            </tr>
          </thead>
          <tbody id="hist-body"></tbody>
        </table>
        <div class="posEmpty" id="hist-empty" style="display:none;">No fills yet.</div>
      </div>
    </div>
  `;
}

function renderHistory(){
  const body = $('hist-body');
  const empty = $('hist-empty');
  if (!body || !empty) return;
  const rows = [];
  const pnlHidden = (typeof _hidePnl === 'function') && _hidePnl();
  for (const f of fills){
    const t = f.ts_ns ? nsToEt(f.ts_ns) : '';
    const cls = (f.realized != null && Number.isFinite(f.realized)) ? (f.realized >= 0 ? 'posUp' : 'posDn') : '';
    let rp = (f.realized != null && Number.isFinite(f.realized)) ? `<span class="${cls}">${Number(f.realized).toFixed(2)}</span>` : '';
    if (pnlHidden && rp) rp = `<span style="color:var(--muted);">•••</span>`;
    rows.push(`
      <tr>
        <td>${t}</td>
        <td>${_escHtml(f.symbol)}</td>
        <td>${_escHtml(f.side)}</td>
        <td>${String(Number(f.qty) || 0)}</td>
        <td>${Number(f.price).toFixed(4)}</td>
        <td>${_escHtml(f.type)}</td>
        <td>${_escHtml(f.orderId)}</td>
        <td>${rp}</td>
      </tr>
    `);
  }
  body.innerHTML = rows.join('');
  empty.style.display = rows.length ? 'none' : 'block';
}

// ---------------- Open Orders ----------------
function makeOpenOrdersHtml(){
  return `
    <div style="display:flex; flex-direction:column; gap:10px; height:100%; min-height:0;">
      <div style="display:flex; align-items:center; justify-content:space-between; gap:10px;">
        <div style="color:var(--muted); font-size:12px; font-weight:800;">Open Orders</div>
        <button class="wbtn" id="ord-clear" title="Cancel all open orders">Cancel All</button>
      </div>
      <div style="flex:1 1 auto; min-height:0; overflow:auto;">
        <table class="posTable">
          <thead>
            <tr>
              <th>Time (ET)</th>
              <th>Order ID</th>
              <th>Ticker</th>
              <th>Side</th>
              <th>Type</th>
              <th>Qty</th>
              <th>Filled</th>
              <th>Rem</th>
              <th>Stop</th>
              <th>Limit</th>
              <th>Status</th>
              <th></th>
            </tr>
          </thead>
          <tbody id="ord-body"></tbody>
        </table>
        <div class="posEmpty" id="ord-empty" style="display:none;">No open orders.</div>
      </div>
    </div>
  `;
}

function _orderRemaining(o){
  const q = Number(o?.qty ?? 0);
  const f = Number(o?.filledQty ?? 0);
  if (!Number.isFinite(q) || !Number.isFinite(f)) return 0;
  return Math.max(0, Math.floor(q - f));
}

function cancelOrder(orderId, ts_ns){
  const o = orders.get(orderId);
  if (!o) return;
  if (o.status !== 'open' && o.status !== 'partial') return;
  o.status = 'cancelled';
  o.cancelledAtNs = (ts_ns ?? playheadNs ?? loadedStartNs ?? null);
  orders.set(o.id, o);
  renderOpenOrders();
}

function renderOpenOrders(){
  const body = $('ord-body');
  const empty = $('ord-empty');
  if (!body || !empty) return;
  const rows = [];
  const list = Array.from(orders.values())
    .filter(o=> o && (o.status === 'open' || o.status === 'partial'))
    .sort((a,b)=> Number(a.ts_intent_ns ?? 0) - Number(b.ts_intent_ns ?? 0));

  for (const o of list){
    const t = o.ts_intent_ns ? nsToEt(o.ts_intent_ns) : '';
    const stop = (o.stopPx != null && Number.isFinite(Number(o.stopPx))) ? Number(o.stopPx).toFixed(4) : '';
    const lim = ((String(o.type).toUpperCase() === 'LMT' || String(o.type).toUpperCase() === 'STOPLMT') && o.limitPx != null && Number.isFinite(Number(o.limitPx))) ? Number(o.limitPx).toFixed(4) : '';
    const rem = _orderRemaining(o);
    rows.push(`
      <tr>
        <td>${t}</td>
        <td>${_escHtml(o.id)}</td>
        <td>${_escHtml(o.symbol)}</td>
        <td>${_escHtml(o.side)}</td>
        <td>${_escHtml(_effectiveType(o))}</td>
        <td>${String(Number(o.qty) || 0)}</td>
        <td>${String(Number(o.filledQty) || 0)}</td>
        <td>${String(rem)}</td>
        <td>${stop}</td>
        <td>${lim}</td>
        <td>${_escHtml(o.status)}</td>
        <td><button class="wbtn" data-act="cancel" data-oid="${_escHtml(o.id)}" style="padding:4px 8px;">Cancel</button></td>
      </tr>
    `);
  }
  body.innerHTML = rows.join('');
  empty.style.display = rows.length ? 'none' : 'block';

  body.querySelectorAll('button[data-act="cancel"]').forEach(btn=>{
    btn.addEventListener('click', (e)=>{
      e.preventDefault();
      const oid = btn.getAttribute('data-oid');
      if (oid) cancelOrder(oid);
    });
  });
}

function _posGet(symbol){
  const key = String(symbol || '').toUpperCase();
  if (!positions.has(key)) positions.set(key, { shares: 0, avgCost: null, realized: 0, fees: 0 });
  return positions.get(key);
}

function _applyFillToPositions(fill){
  const sym = String(fill.symbol || '').toUpperCase();
  const qty = Math.floor(Number(fill.qty));
  const px = Number(fill.price);
  const side = String(fill.side || 'BUY').toUpperCase();
  if (!sym || !Number.isFinite(qty) || qty <= 0 || !Number.isFinite(px) || px <= 0) return { realized: null };

  const feeRaw = Number(fill.fee);
  const fee = Number.isFinite(feeRaw) ? feeRaw : 0;
  const pos = _posGet(sym);
  const prevSh = Number(pos.shares || 0);
  const prevCost = (pos.avgCost == null) ? null : Number(pos.avgCost);
  const delta = (side === 'BUY') ? qty : -qty;
  const nextSh = prevSh + delta;

  // Fees are a cost on EVERY fill, including opening ones. Booking them into realized P&L (rather
  // than into avgCost) keeps the cost basis a true price and matches how a broker reports them.
  pos.fees = Number(pos.fees || 0) + fee;
  if (fee !== 0) pos.realized = Number(pos.realized || 0) - fee;

  let realized = 0;
  if (prevSh === 0 || prevCost == null || !Number.isFinite(prevCost)) {
    // opening new position
    pos.shares = nextSh;
    pos.avgCost = (nextSh === 0) ? null : px;
  } else if ((prevSh > 0 && delta > 0) || (prevSh < 0 && delta < 0)) {
    // increasing same direction: weighted average cost
    const a0 = Math.abs(prevSh);
    const a1 = Math.abs(delta);
    const aN = Math.abs(nextSh);
    pos.avgCost = (aN > 0) ? ((a0 * prevCost + a1 * px) / aN) : null;
    pos.shares = nextSh;
  } else {
    // reducing/closing/flipping
    const closeQty = Math.min(Math.abs(delta), Math.abs(prevSh));
    const signPrev = (prevSh >= 0) ? 1 : -1;
    realized = closeQty * (px - prevCost) * signPrev;
    pos.realized = Number(pos.realized || 0) + realized;
    pos.shares = nextSh;
    if (nextSh === 0) {
      pos.avgCost = null;
    } else if ((prevSh > 0 && nextSh < 0) || (prevSh < 0 && nextSh > 0)) {
      // flipped: leftover opened at fill price
      pos.avgCost = px;
    } else {
      // partially reduced: keep same cost
      pos.avgCost = prevCost;
    }
  }
  // Reported realized for the fill is net of its own cost, so the history column and the position
  // total agree.
  return { realized: realized - fee, gross: realized, fee };
}

function _bestPxForMarket(side){
  const s = String(side || 'BUY').toUpperCase();
  const bid = Number(currentBook?.bids?.[0]?.[0]);
  const ask = Number(currentBook?.asks?.[0]?.[0]);
  const lastPx = Number(lastTrade?.price);
  if (s === 'BUY') {
    if (Number.isFinite(ask) && ask > 0) return ask;
    if (Number.isFinite(lastPx) && lastPx > 0) return lastPx;
    if (Number.isFinite(bid) && bid > 0) return bid;
  } else {
    if (Number.isFinite(bid) && bid > 0) return bid;
    if (Number.isFinite(lastPx) && lastPx > 0) return lastPx;
    if (Number.isFinite(ask) && ask > 0) return ask;
  }
  return null;
}

function _canFillLimitNow(order){
  const side = String(order.side).toUpperCase();
  const lim = Number(order.limitPx);
  if (!Number.isFinite(lim)) return null;
  const bid = Number(currentBook?.bids?.[0]?.[0]);
  const ask = Number(currentBook?.asks?.[0]?.[0]);
  if (side === 'BUY') {
    if (Number.isFinite(ask) && ask > 0 && ask <= lim) return { price: ask };
  } else {
    if (Number.isFinite(bid) && bid > 0 && bid >= lim) return { price: bid };
  }
  return null;
}

/**
 * Last-line risk gate, applied to EVERY fill regardless of which path produced it.
 *
 * Placement-time checks alone were insufficient: several orders could each pass individually
 * against the current position, then all rest and all fill, jointly breaching the limit.
 * Returns the (possibly reduced) quantity that may fill, or 0 to block it entirely.
 */
function _permittedFillQty(order, price, qty){
  const q = Math.floor(Number(qty));
  if (!Number.isFinite(q) || q <= 0) return 0;
  const sym = String(order?.symbol || '').toUpperCase();
  const side = String(order?.side || '').toUpperCase();

  if (side === 'SELL' && !_allowShorting()) {
    const pos = positions?.get?.(sym);
    const sh = Math.max(0, Number(pos?.shares ?? 0));
    // Only the shares actually held may be sold; trim rather than reject so a partially
    // fillable sell still reduces the position.
    if (sh <= 0) return 0;
    return Math.min(q, sh);
  }

  if (side === 'BUY') {
    const chk = _wouldExceedBuyingPowerOnBuy({
      symbol: sym, qty: q, type: 'LMT', limitPx: price, excludeOrderId: order?.id,
    });
    if (!chk.ok) return 0;
  }
  return q;
}

/**
 * With shorting disabled, working sells may jointly exceed the position (a stop plus a target, or a
 * "sell all" sent while an earlier partial exit still rests). Once the position is flat every one of
 * them could only open a short, so they are cancelled rather than left resting as dead orders.
 * Returns the number cancelled.
 */
function _cancelSellsOnceFlat(symbol, ts_ns){
  if (_allowShorting()) return 0;
  const sym = String(symbol || '').toUpperCase();
  const sh = Number(positions?.get?.(sym)?.shares ?? 0);
  if (sh > 0) return 0;
  let n = 0;
  for (const o of orders.values()){
    if (!o || String(o.symbol).toUpperCase() !== sym) continue;
    if (String(o.side).toUpperCase() !== 'SELL') continue;
    if (o.status !== 'open' && o.status !== 'partial') continue;
    o.status = 'cancelled';
    o.cancelledAtNs = (ts_ns ?? playheadNs ?? null);
    orders.set(o.id, o);
    n += 1;
  }
  return n;
}

/** Records a fill. Returns the quantity actually filled (0 if the risk gate blocked it). */
function _recordFill(order, price, fillQty, ts_ns){
  const px = Number(price);
  const qty = _permittedFillQty(order, px, fillQty);
  if (!Number.isFinite(qty) || qty <= 0 || !Number.isFinite(px) || px <= 0) return 0;
  const fee = _feesForFill(order.side, qty, px);
  const fill = {
    id: `F${++_fillSeq}`,
    orderId: order.id,
    ts_ns,
    symbol: order.symbol,
    side: order.side,
    qty,
    price: px,
    type: _effectiveType(order),
    fee,
    realized: null,
  };
  const r = _applyFillToPositions(fill);
  if (r && r.realized != null && Number.isFinite(r.realized)) fill.realized = r.realized;
  fills.push(fill);
  order.filledQty = Number(order.filledQty || 0) + qty;
  const rem = _orderRemaining(order);
  order.status = rem === 0 ? 'filled' : 'partial';
  orders.set(order.id, order);
  if (String(order.side).toUpperCase() === 'SELL') {
    const n = _cancelSellsOnceFlat(order.symbol, ts_ns);
    if (n && typeof setStatus === 'function') setStatus(`Position flat; cancelled ${n} leftover SELL order${n === 1 ? '' : 's'}`);
  }
  _scheduleTradingRender();
  // Journal + chart markers. typeof-guarded: this function also runs inside the test sandbox,
  // which loads it without the practice/marker modules.
  try { if (typeof _practicePostFill === 'function') _practicePostFill(fill); } catch {}
  try { if (typeof refreshBotMarkers === 'function') refreshBotMarkers(); } catch {}
  try { if (typeof _notifyFill === 'function') _notifyFill(order, fill); } catch {}
  return qty;
}

function maybeTriggerStopsFromTrade(tr){
  if (!tr) return;
  const ts = Number(tr.ts_event ?? null);
  const px = Number(tr.price ?? null);
  if (!Number.isFinite(ts) || !Number.isFinite(px) || px <= 0) return;

  const candidates = Array.from(orders.values())
    .filter(o=>{
      if (!o) return false;
      const t = String(o.type || '').toUpperCase();
      if (t !== 'STOP' && t !== 'STOPLMT') return false;
      if (o.triggered) return false; // already fired; now behaves as MKT/LMT
      if (o.status !== 'open' && o.status !== 'partial') return false;
      if (o.cancelledAtNs != null) return false;
      if (!Number.isFinite(Number(o.stopPx))) return false;
      return true;
    })
    .sort((a,b)=> Number(a.ts_intent_ns ?? 0) - Number(b.ts_intent_ns ?? 0));

  for (const o of candidates){
    const side = String(o.side || '').toUpperCase();
    const stopPx = Number(o.stopPx);
    if (!Number.isFinite(stopPx) || stopPx <= 0) continue;
    const trig = (side === 'BUY') ? (px >= stopPx) : (px <= stopPx);
    if (!trig) continue;

    // Buying power check at trigger-time for BUY stops/stop-limits (best-effort)
    if (side === 'BUY') {
      const rem = _orderRemaining(o);
      const chk = _wouldExceedBuyingPowerOnBuy({ symbol: o.symbol, qty: rem, type: o.type, limitPx: o.limitPx, stopPx: o.stopPx, excludeOrderId: o.id });
      if (!chk.ok) {
        o.status = 'rejected';
        orders.set(o.id, o);
        renderOpenOrders();
        setErr(`Rejected ${o.id}: ${chk.reason || 'buying power exceeded'}`);
        continue;
      }
    }

    // Enforce no-shorting at trigger time too (positions could have changed since placement). A stop
    // larger than what is still held is allowed to fire: its fills are capped at the shares held.
    if (!_allowShorting() && side === 'SELL') {
      const held = Number(positions?.get?.(String(o.symbol || '').toUpperCase())?.shares ?? 0);
      if (!(held > 0)) {
        o.status = 'rejected';
        orders.set(o.id, o);
        renderOpenOrders();
        setErr(`Rejected ${o.id}: shorting disabled`);
        continue;
      }
    }

    // Activate: a triggered STOP behaves as MKT, a triggered STOPLMT as LMT. We set a flag rather
    // than overwriting o.type so the trigger can be undone on rewind. The routing-latency clock
    // starts at the trigger (a stop only "exists" as a live order once it fires).
    o.triggered = true;
    o.triggeredAtNs = ts;
    o.eligibleAtNs = _eligibleAtNs(ts);
    orders.set(o.id, o);

    // If still in-flight (latency), let maybeFillOrders fill it once the playhead reaches eligibility.
    if (!_orderActivated(o)) { renderOpenOrders(); continue; }

    // Try to fill immediately if it became aggressive/marketable.
    if (_effectiveType(o) === 'MKT') {
      const filled = _sweepAgainstBook(o, ts);
      if (filled === 0) {
        const mpx = _bestPxForMarket(side);
        if (mpx != null) _recordFill(o, mpx, _orderRemaining(o), ts);
      }
      continue;
    }
    if (_effectiveType(o) === 'LMT') {
      const ok = _canFillLimitNow(o);
      if (ok) _sweepAgainstBook(o, ts);
      else {
        // If passive, queueAhead estimate at our limit price (rough).
        const lim = Number(o.limitPx);
        const bookSide = (side === 'BUY') ? (currentBook?.bids || []) : (currentBook?.asks || []);
        let qa = 0;
        for (const lv of bookSide){
          const pxx = Number(lv?.[0]);
          const sz = Math.floor(Number(lv?.[1] ?? 0));
          if (Number.isFinite(pxx) && Number.isFinite(sz) && sz > 0 && pxx === lim) { qa = sz; break; }
        }
        o.queueAhead = qa;
        o.passive = true; // triggered stop-limit that landed passive: prints only, behind the queue
        orders.set(o.id, o);
        renderOpenOrders();
      }
    }
  }
}

function _sweepAgainstBook(order, ts_ns){
  if (!order || (order.status !== 'open' && order.status !== 'partial')) return 0;
  if (order.cancelledAtNs != null) return 0;
  let rem = _orderRemaining(order);
  if (rem <= 0) return 0;
  const side = String(order.side).toUpperCase();
  const type = _effectiveType(order);
  const lim = (type === 'LMT') ? Number(order.limitPx) : null;

  const levels = (side === 'BUY') ? (currentBook?.asks || []) : (currentBook?.bids || []);
  let filled = 0;
  for (const lv of levels){
    if (rem <= 0) break;
    const px = Number(lv?.[0]);
    const sz = Math.floor(Number(lv?.[1] ?? 0));
    if (!Number.isFinite(px) || px <= 0 || !Number.isFinite(sz) || sz <= 0) continue;
    if (type === 'LMT' && Number.isFinite(lim)) {
      if (side === 'BUY' && px > lim) break;
      if (side === 'SELL' && px < lim) break;
    }
    // An aggressive order that sweeps a level gets the size displayed there. Capping at a fraction
    // left a permanent residue that re-swept the same level on the next frame, extracting far more
    // liquidity over time than ever existed.
    const avail = Math.max(0, sz);
    if (avail <= 0) continue;
    const q = Math.min(rem, avail);
    // Use the ACTUAL filled quantity: the risk gate in _recordFill may trim or block it, and
    // assuming `q` filled would corrupt the remaining-quantity accounting.
    const got = _recordFill(order, px, q, ts_ns);
    if (got <= 0) break;
    rem -= got;
    filled += got;
  }

  // Size-based slippage: a market order that exhausts the visible top-10 book must
  // sweep deeper, hidden liquidity at progressively worse prices. We model that tail
  // deterministically: the further your remaining size exceeds the displayed depth,
  // the more ticks of slippage. Limit orders are never slipped past their limit (the
  // loop above already respects `lim`), so this only applies to true market orders.
  if (rem > 0 && type === 'MKT' && _slippageEnabled() && levels.length > 0) {
    let visDepth = 0;
    for (const lv of levels){
      const z = Math.floor(Number(lv?.[1] ?? 0));
      if (z > 0) visDepth += z;
    }
    const worst = levels[levels.length - 1];
    let basePx = Number(worst?.[0]);
    if (!Number.isFinite(basePx) || basePx <= 0) basePx = _bestPxForMarket(side);
    if (Number.isFinite(basePx) && basePx > 0) {
      const tick = _tickFor(basePx);
      const mult = Math.max(1, Math.ceil(rem / Math.max(1, visDepth)));
      const ticks = _slippageTicks() * mult;
      const sign = (side === 'BUY') ? 1 : -1;
      // Clamp to +/-5% of the base price. Unclamped, a large `mult` drove a SELL price negative,
      // where Math.max(tick, ...) floored it at one tick and booked a catastrophic phantom loss.
      const raw = basePx + sign * tick * ticks;
      const slipPx = Math.min(basePx * 1.05, Math.max(basePx * 0.95, raw));
      const got = _recordFill(order, slipPx, rem, ts_ns);
      filled += got;
      rem -= got;
    }
  }

  // if we couldn't fill anything against book, don't change status
  if (filled === 0) return 0;
  return filled;
}

function maybeFillOrders(){
  const nowNs = (playheadNs ?? loadedStartNs ?? null);
  // aggressive fills (MKT + marketable LMT) vs book liquidity, partial fill supported
  for (const o of orders.values()){
    if (!o) continue;
    if (o.status !== 'open' && o.status !== 'partial') continue;
    if (o.cancelledAtNs != null) continue;
    if (!_orderActivated(o)) continue; // still in-flight (routing latency)
    const et = _effectiveType(o);
    if (et === 'MKT') {
      const filled = _sweepAgainstBook(o, nowNs);
      if (filled === 0) {
        // Book is empty/unavailable: complete a now-live market at best-effort price.
        const px = _bestPxForMarket(String(o.side).toUpperCase());
        if (px != null) _recordFill(o, px, _orderRemaining(o), nowNs);
      }
      continue;
    }
    if (et === 'LMT') {
      // A PASSIVE limit (one that rested behind the queue rather than arriving marketable) must not
      // sweep the book as an aggressor when the market later reaches it -- that handed it multiple
      // price levels, at prices better than its own limit, with no queue position. Passive orders
      // fill only against prints at or through their limit, in maybeFillFromTrade.
      if (o.passive) continue;
      const ok = _canFillLimitNow(o);
      if (ok) _sweepAgainstBook(o, nowNs);
    }
  }
}

function maybeFillFromTrade(tr){
  if (!tr) return;
  const ts = Number(tr.ts_event ?? null);
  const px = Number(tr.price ?? null);
  const sz = Math.floor(Number(tr.size ?? 0));
  if (!Number.isFinite(ts) || !Number.isFinite(px) || px <= 0 || !Number.isFinite(sz) || sz <= 0) return;

  const cls = classifyTrade(px); // 'bid' (sell hitting bid) or 'ask' (buy lifting ask) or 'mid'
  if (cls !== 'bid' && cls !== 'ask') return;

  const wantSide = (cls === 'bid') ? 'BUY' : 'SELL';
  const candidates = Array.from(orders.values())
    .filter(o=>{
      if (!o) return false;
      if (o.status !== 'open' && o.status !== 'partial') return false;
      if (o.cancelledAtNs != null) return false;
      if (_effectiveType(o) !== 'LMT') return false;
      if (!_orderActivated(o)) return false; // not yet live (routing latency)
      if (String(o.side).toUpperCase() !== wantSide) return false;
      const lim = Number(o.limitPx);
      if (!Number.isFinite(lim)) return false;
      // A print fills a resting limit if it happened AT or THROUGH the limit price. Requiring exact
      // float equality left sub-dollar limits (quoted to 4 decimals) resting forever, and ignored
      // prints that traded straight through the level.
      const through = (String(o.side).toUpperCase() === 'BUY') ? (px <= lim) : (px >= lim);
      if (!through && !_samePx(lim, px)) return false;
      // do not double-fill marketable LMTs here; those are handled against book
      return o.passive || _canFillLimitNow(o) == null;
    })
    .sort((a,b)=> Number(a.ts_intent_ns ?? 0) - Number(b.ts_intent_ns ?? 0));

  if (!candidates.length) return;

  let vol = sz;
  for (const o of candidates){
    if (vol <= 0) break;
    // An earlier fill in this loop may have cancelled it (see _cancelSellsOnceFlat).
    if (o.status !== 'open' && o.status !== 'partial') continue;
    let rem = _orderRemaining(o);
    if (rem <= 0) continue;
    // queueAhead: volume in front of us at that price (very rough FIFO approximation)
    if (o.queueAhead == null) o.queueAhead = 0;
    const qAhead = Math.max(0, Math.floor(Number(o.queueAhead || 0)));
    const consume = Math.min(qAhead, vol);
    o.queueAhead = qAhead - consume;
    vol -= consume;
    if (vol <= 0) { orders.set(o.id, o); continue; }
    // Once the queue ahead of us is consumed, the remainder of the print is ours up to our size.
    // Scaling it down again meant a print exactly equal to (queueAhead + our size) only filled us
    // partially, which cannot happen to an order at the front of the queue.
    const q = Math.min(rem, vol);
    if (q <= 0) { orders.set(o.id, o); continue; }
    // A passive order never receives a better price than its own limit, even when the print traded
    // through the level -- the queue in front of it would have absorbed the improvement.
    const lim = Number(o.limitPx);
    const fillPx = Number.isFinite(lim) ? lim : px;
    const got = _recordFill(o, fillPx, q, ts);
    vol -= got;
  }
}

function placeOrder({symbol, side, type, qty, limitPx, stopPx, route, tif, display}){
  const sym = String(symbol || '').trim().toUpperCase();
  const s = String(side || 'BUY').toUpperCase();
  const t = String(type || 'MKT').toUpperCase();
  const q = Math.floor(Number(qty));
  const lim = (limitPx == null) ? null : Number(limitPx);
  const stp = (stopPx == null) ? null : Number(stopPx);
  const ts_ns = (playheadNs ?? loadedStartNs ?? null);
  if (!sym) { setErr('Order: missing symbol'); return null; }
  if (s !== 'BUY' && s !== 'SELL') { setErr('Order: invalid side'); return null; }
  if (t !== 'MKT' && t !== 'LMT' && t !== 'STOP' && t !== 'STOPLMT') { setErr('Order: invalid type'); return null; }
  if (!Number.isFinite(q) || q <= 0) { setErr('Order: invalid qty'); return null; }
  if ((t === 'LMT' || t === 'STOPLMT') && (!Number.isFinite(lim) || lim == null || lim <= 0)) { setErr('Order: invalid limit price'); return null; }
  if ((t === 'STOP' || t === 'STOPLMT') && (!Number.isFinite(stp) || stp == null || stp <= 0)) { setErr('Order: invalid stop price'); return null; }

  if (typeof _dailyLossLockout === 'function') {
    const lock = _dailyLossLockout(sym, s, q);
    if (lock) { setErr(`Order: ${lock}`); return null; }
  }

  if (s === 'BUY') {
    const chk = _wouldExceedBuyingPowerOnBuy({ symbol: sym, qty: q, type: t, limitPx: lim, stopPx: stp });
    if (!chk.ok) { setErr(`Order: ${chk.reason || 'buying power exceeded'}`); return null; }
  }

  // Only the held position limits a new sell. Working sells may overlap it (e.g. a stop and a target
  // both sized to the full position): _permittedFillQty caps every fill at the shares held, and
  // _cancelSellsOnceFlat retires the leftovers when the position closes, so this can never go short.
  if (!_allowShorting() && s === 'SELL') {
    if (_wouldGoShort(sym, 'SELL', q, { countWorking: false })) { setErr('Order: shorting disabled'); return null; }
  }

  const id = `O${++_orderSeq}`;
  // Stop/stop-limit orders begin their latency clock when triggered, not at intent.
  const eligibleAtNs = (t === 'STOP' || t === 'STOPLMT') ? null : _eligibleAtNs(ts_ns);
  const order = {
    id,
    ts_intent_ns: ts_ns,
    eligibleAtNs,
    symbol: sym,
    side: s,
    type: t,
    qty: q,
    stopPx: (t === 'STOP' || t === 'STOPLMT') ? stp : null,
    triggered: false,
    triggeredAtNs: null,
    limitPx: (t === 'LMT' || t === 'STOPLMT') ? lim : null,
    route,
    tif,
    display,
    status: 'open',
    filledQty: 0,
    cancelledAtNs: null,
    queueAhead: 0,
  };
  orders.set(id, order);
  renderOpenOrders();

  if (t === 'STOP' || t === 'STOPLMT') {
    setStatus(`Accepted ${s} ${q} ${sym} ${t} (stop ${Number(stp).toFixed(4)}${t==='STOPLMT' ? `, limit ${Number(lim).toFixed(4)}` : ''})`);
    return id;
  }

  if (t === 'MKT') {
    // Routing latency: if the order hasn't reached the market yet, rest it; maybeFillOrders
    // will fill it against the book as it actually is once the playhead reaches eligibility.
    if (!_orderActivated(order)) {
      setStatus(`Routing ${s} ${q} ${sym} MKT (~${_latencyMs()}ms)…`);
      orders.set(id, order);
      renderOpenOrders();
      return id;
    }
    // fill as much as available from book now; remainder stays open and will continue to fill on subsequent book updates
    const filled = _sweepAgainstBook(order, ts_ns);
    if (filled === 0) {
      const px = _bestPxForMarket(s);
      if (px == null) { setErr('Order: no market price available (need book or last trade)'); order.status='rejected'; orders.set(id, order); renderOpenOrders(); return null; }
      // if we only have last trade, fill entire order at that print price (best-effort)
      _recordFill(order, px, _orderRemaining(order), ts_ns);
    }
    const rem = _orderRemaining(order);
    setStatus(rem === 0 ? `Filled ${s} ${q} ${sym} MKT` : `Partially filled ${s} ${sym} MKT (rem ${rem})`);
    return id;
  }

  // LMT: if marketable now, fill against book up to liquidity; remainder rests.
  // If passive (not marketable), estimate queueAhead using current L2 size at that price level (rough).
  const ok = _canFillLimitNow(order);
  if (ok && !_orderActivated(order)) {
    // Marketable, but still in-flight due to routing latency: rest it; maybeFillOrders
    // will sweep it once eligible (the book may have moved away by then).
    setStatus(`Routing ${s} ${q} ${sym} LMT @ ${Number(lim).toFixed(4)} (~${_latencyMs()}ms)…`);
    orders.set(id, order);
    renderOpenOrders();
  } else if (ok) {
    _sweepAgainstBook(order, ts_ns);
    const rem = _orderRemaining(order);
    setStatus(rem === 0
      ? `Filled ${s} ${q} ${sym} LMT (limit ${Number(lim).toFixed(4)})`
      : `Partially filled ${s} ${sym} LMT (rem ${rem}, limit ${Number(lim).toFixed(4)})`);
  } else {
    // queueAhead estimation: existing size on our side at the same price
    const bookSide = (s === 'BUY') ? (currentBook?.bids || []) : (currentBook?.asks || []);
    let qa = 0;
    for (const lv of bookSide){
      const px = Number(lv?.[0]);
      const sz = Math.floor(Number(lv?.[1] ?? 0));
      if (Number.isFinite(px) && Number.isFinite(sz) && sz > 0 && px === Number(lim)) { qa = sz; break; }
    }
    order.queueAhead = qa;
    order.passive = true; // rested without being marketable: fills only from prints, behind the queue
    orders.set(id, order);
    renderOpenOrders();
    setStatus(`Accepted ${s} ${q} ${sym} LMT @ ${Number(lim).toFixed(4)} (resting; queue≈${qa})`);
  }
  return id;
}

function resetTradingToTime(ts_ns){
  const t = (ts_ns == null) ? null : Number(ts_ns);
  if (t == null || !Number.isFinite(t)) return;

  // prune fills after time
  fills = fills.filter(f=> Number(f.ts_ns) <= t);

  // reset positions
  positions.clear();

  // reset orders to open/filled based on remaining fills
  const fillsByOrder = new Map();
  for (const f of fills){
    if (!fillsByOrder.has(f.orderId)) fillsByOrder.set(f.orderId, []);
    fillsByOrder.get(f.orderId).push(f);
  }
  for (const o of orders.values()){
    const oi = Number(o.ts_intent_ns);
    if (Number.isFinite(oi) && oi > t) {
      orders.delete(o.id);
      continue;
    }
    const fs = fillsByOrder.get(o.id) || [];
    const filledQty = fs.reduce((a,x)=>a + Number(x.qty || 0), 0);
    o.filledQty = filledQty;

    // Un-trigger stops whose trigger is now in the future. Without this, a rewound stop kept its
    // triggered state (and its eligibleAtNs) and filled as a live market order at a time when it
    // had never fired.
    const trigAt = Number(o.triggeredAtNs);
    const isStop = (String(o.type || '').toUpperCase() === 'STOP' || String(o.type || '').toUpperCase() === 'STOPLMT');
    if (o.triggered && Number.isFinite(trigAt) && trigAt > t) {
      o.triggered = false;
      o.triggeredAtNs = null;
      o.eligibleAtNs = null;
    }
    if (isStop && !o.triggered) o.eligibleAtNs = null;

    // respect cancels that occurred before/at t
    if (o.cancelledAtNs != null && Number(o.cancelledAtNs) <= t) {
      o.status = 'cancelled';
    } else if (o.status === 'rejected') {
      // A rejection is terminal. Recomputing status from fill count alone resurrected rejected
      // orders as 'open', letting them fill and bypass the risk check that rejected them.
      o.cancelledAtNs = null;
    } else {
      o.cancelledAtNs = null;
      o.status = (filledQty >= Number(o.qty)) ? 'filled' : (filledQty > 0 ? 'partial' : 'open');
    }
    orders.set(o.id, o);
  }

  // rebuild positions by reapplying fills in chronological order
  const sorted = fills.slice().sort((a,b)=>Number(a.ts_ns)-Number(b.ts_ns));
  for (const f of sorted){
    const r = _applyFillToPositions(f);
    if (r && r.realized != null && Number.isFinite(r.realized)) f.realized = r.realized;
  }
  // keep fills in original order (chronological display is nicer)
  fills = sorted;
  renderPositions();
  renderHistory();
  renderOpenOrders();
  try { if (typeof refreshBotMarkers === 'function') refreshBotMarkers(); } catch {}
}

function makeChartHtml(chartId){
  return `
    <div class="chartCol" style="display:flex; flex-direction:column; gap:8px; height:100%; min-height:0;">
    <div class="controlsRow" style="display:flex; gap:8px; flex-wrap:wrap; align-items:center;">
    </div>
    <div class="ohlcHud" style="margin-top:6px; color: var(--muted); font-size: 12px; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, 'Liberation Mono', monospace; min-height: 16px;"></div>
    <div class="chartWrap" style="flex: 1 1 auto; min-height: 220px;">
      <div class="tfOverlay" style="position:absolute; left:10px; top:10px; z-index:5; display:flex; gap:8px; align-items:center; padding:6px; border:1px solid var(--grid); border-radius:10px; background: rgba(15,23,35,0.85);">
        <button class="wbtn tfBtn" data-tf="1s" style="padding:4px 8px;">1s</button>
        <button class="wbtn tfBtn" data-tf="10s" style="padding:4px 8px;">10s</button>
        <button class="wbtn tfBtn" data-tf="1m" style="padding:4px 8px;">1m</button>
        <button class="wbtn tfBtn" data-tf="5m" style="padding:4px 8px;">5m</button>
        <button class="wbtn indGear" title="Indicator settings" aria-label="Indicator settings" style="padding:4px 8px;">⚙</button>
      </div>
      <div class="indPanel" style="display:none; position:absolute; left:10px; top:52px; z-index:6; width:260px; padding:10px; border:1px solid var(--grid); border-radius:10px; background: rgba(15,23,35,0.95);">
        <div style="display:flex; justify-content:space-between; align-items:center; gap:10px;">
          <div style="color:var(--muted); font-weight:700; font-size:12px;">Indicator settings</div>
          <button class="wbtn indClose" style="padding:4px 8px;">Close</button>
        </div>
        <div style="height:10px;"></div>
        <div style="display:flex; flex-direction:column; gap:8px;">
          <label class="hint" style="display:flex; align-items:center; gap:8px;"><input type="checkbox" class="indEma" checked/> EMA</label>
          <label class="hint" style="display:flex; align-items:center; gap:8px;"><input type="checkbox" class="indSma"/> SMA</label>
          <label class="hint" style="display:flex; align-items:center; gap:8px;"><input type="checkbox" class="indVwap"/> VWAP</label>
          <label class="hint" style="display:flex; align-items:center; gap:8px;"><input type="checkbox" class="indMacd"/> MACD</label>
        </div>
        <div style="height:14px;"></div>
        <div style="color:var(--muted); font-size:12px; font-weight:700;">EMA</div>
        <div style="height:6px;"></div>
        <label class="hint">Length <input class="emaPeriod" type="number" min="2" step="1" value="9" style="width:90px;"/></label>
        <div style="height:12px;"></div>
        <div style="color:var(--muted); font-size:12px; font-weight:700;">SMA</div>
        <div style="height:6px;"></div>
        <label class="hint">Period <input class="smaPeriod" type="number" min="2" step="1" value="20" style="width:90px;"/></label>
        <div style="height:12px;"></div>
        <div style="color:var(--muted); font-size:12px; font-weight:700;">VWAP</div>
        <div style="height:6px;"></div>
        <label class="hint">Rolling bars (0=session) <input class="vwapPeriod" type="number" min="0" step="1" value="0" style="width:90px;"/></label>
        <div style="height:12px;"></div>
        <div style="color:var(--muted); font-size:12px; font-weight:700;">MACD</div>
        <div style="height:6px;"></div>
        <label class="hint">Fast <input class="macdFast" type="number" min="2" step="1" value="12" style="width:70px;"/></label>
        <label class="hint" style="margin-left:8px;">Slow <input class="macdSlow" type="number" min="2" step="1" value="26" style="width:70px;"/></label>
        <label class="hint" style="margin-left:8px;">Signal <input class="macdSignal" type="number" min="1" step="1" value="9" style="width:70px;"/></label>
        <div style="height:12px;"></div>
        <button class="wbtn indApply" style="padding:6px 10px;">Apply</button>
      </div>
      <div class="tvStack" style="position:absolute; inset:0; display:flex; flex-direction:column;">
        <div class="tvMain" style="flex:1 1 auto; min-height:120px;"></div>
        <div class="tvMacdWrap" style="height:140px; display:none; border-top:1px solid rgba(34,48,69,0.55);">
          <div class="tvMacd" style="width:100%; height:100%;"></div>
        </div>
      </div>
    </div>
    <div class="chartHud">
      <span class="pill">Scroll: pan</span>
      <span class="pill">Wheel: zoom</span>
      <span class="pill hud"></span>
    </div>
    </div>
  `;
}

function createChartWindow(tf){
  const id = `chart-${++chartSeq}`;
  const win = makeWindow({
    id,
    title: `Chart (${tf})`,
    x: 460 + (chartSeq-1)*30,
    y: 12 + (chartSeq-1)*30,
    w: 820,
    h: 680,
    bodyHtml: makeChartHtml(id)
  });
  // Chart-specific window behavior (edge-drag handles, etc.)
  try { win.classList.add('chartWin'); } catch {}
  const wrap = win.querySelector('.chartWrap');
  const container = win.querySelector('.tvMain');
  const macdWrap = win.querySelector('.tvMacdWrap');
  const macdContainer = win.querySelector('.tvMacd');
  const hudEl = win.querySelector('.hud');
  const ohlcEl = win.querySelector('.ohlcHud');

  const chart = {
    id,
    win,
    wrap,
    container,
    macdWrap,
    macdContainer,
    tv: null,
    candleSeries: null,
    volSeries: null,
    // indicator UI + settings
    indEmaEl: win.querySelector('.indEma'),
    indSmaEl: win.querySelector('.indSma'),
    indVwapEl: win.querySelector('.indVwap'),
    indMacdEl: win.querySelector('.indMacd'),
    indGearEl: win.querySelector('.indGear'),
    indPanelEl: win.querySelector('.indPanel'),
    emaPeriodEl: win.querySelector('.emaPeriod'),
    smaPeriodEl: win.querySelector('.smaPeriod'),
    vwapPeriodEl: win.querySelector('.vwapPeriod'),
    macdFastEl: win.querySelector('.macdFast'),
    macdSlowEl: win.querySelector('.macdSlow'),
    macdSignalEl: win.querySelector('.macdSignal'),
    indCloseEl: win.querySelector('.indClose'),
    indApplyEl: win.querySelector('.indApply'),
    emaPeriod: 9,
    smaPeriod: 20,
    vwapPeriod: 0,
    macdFast: 12,
    macdSlow: 26,
    macdSignal: 9,
    emaSeries: null,
    smaSeries: null,
    vwapSeries: null,
    macdTv: null,
    macdLineSeries: null,
    macdSignalSeries: null,
    macdHistSeries: null,
    _indDirty: true,
    hudEl,
    ohlcEl,
    tf: tf,
    candles: [],
    sse: null,
    // lightweight redraw throttle: one frame handle (_requestFrame) at a time
    _redraw: null,
    liveBucket: null, // current in-progress TF bucket (all timeframes)
    pendingCandles: new Map(), // t -> candle (buffered until complete so we don't leak future OHLC)
    loadingMore: false,
    canLoadMore: true,
    _tvNeedsSetData: true,
    // Zoom/scroll behavior:
    // - We only auto-fit on initial snapshot load (otherwise setData causes periodic zoom-outs).
    _fitNext: true,
    // Time range currently held by the candlestick series. First bar: preserves the user's view
    // when history is prepended (loadMoreHistory). Last bar: where tvUpdateLast resumes appending.
    _tvSeriesFirstT: null,
    _tvSeriesLastT: null,
  };
  charts.set(id, chart);

  // init chart + resize observer
  tvInit(chart);
  const ro = new ResizeObserver(()=> tvResize(chart));
  ro.observe(wrap);
  chart._ro = ro;
  function setTf(tfNext){
    chart.tf = tfNext;
    win.querySelector('.wlabel').textContent = `Chart (${chart.tf})`;
    // highlight selected
    win.querySelectorAll('.tfBtn').forEach(b=>{
      const on = (b.getAttribute('data-tf') === tfNext);
      b.style.background = on ? '#14304f' : '#0f1723';
      b.style.borderColor = on ? '#2f5a8a' : 'var(--grid)';
    });
    // Update seconds visibility for axis labels (1s/10s only)
    try { chart.tv?.applyOptions?.({ timeScale: { secondsVisible: (tfNext === '1s' || tfNext === '10s') } }); } catch {}
    try { chart.macdTv?.applyOptions?.({ timeScale: { secondsVisible: (tfNext === '1s' || tfNext === '10s') } }); } catch {}
  }
  setTf(tf);

  win.querySelectorAll('.tfBtn').forEach(btn=>{
    btn.addEventListener('click', async ()=>{
      const next = btn.getAttribute('data-tf') || '1s';
      // Stop old TF candle stream immediately to avoid mixing old/new TF updates while the snapshot loads.
      try { if (chart.sse) { chart.sse.close(); chart.sse = null; } } catch {}
      setTf(next);
      await loadChartSnapshot(chart);
      // Restart the multiplexed stream so the new timeframe is included in the candle set.
      restartUnifiedStream();
    });
  });

  // indicator panel wiring
  const openPanel = ()=>{ chart.indPanelEl.style.display = 'block'; };
  const closePanel = ()=>{ chart.indPanelEl.style.display = 'none'; };
  chart.indGearEl?.addEventListener('click', ()=>{
    // sync UI to current values
    chart.emaPeriodEl.value = String(chart.emaPeriod);
    chart.smaPeriodEl.value = String(chart.smaPeriod);
    chart.vwapPeriodEl.value = String(chart.vwapPeriod);
    chart.macdFastEl.value = String(chart.macdFast);
    chart.macdSlowEl.value = String(chart.macdSlow);
    chart.macdSignalEl.value = String(chart.macdSignal);
    openPanel();
  });
  chart.indCloseEl?.addEventListener('click', closePanel);
  chart.indApplyEl?.addEventListener('click', ()=>{
    const emaP = parseInt(chart.emaPeriodEl.value || '9', 10);
    const smaP = parseInt(chart.smaPeriodEl.value || '20', 10);
    const vwapP = parseInt(chart.vwapPeriodEl.value || '0', 10);
    const mf = parseInt(chart.macdFastEl.value || '12', 10);
    const ms = parseInt(chart.macdSlowEl.value || '26', 10);
    const msi = parseInt(chart.macdSignalEl.value || '9', 10);
    chart.emaPeriod = Math.max(2, Number.isFinite(emaP) ? emaP : 9);
    chart.smaPeriod = Math.max(2, Number.isFinite(smaP) ? smaP : 20);
    chart.vwapPeriod = Math.max(0, Number.isFinite(vwapP) ? vwapP : 0);
    chart.macdFast = Math.max(2, Number.isFinite(mf) ? mf : 12);
    chart.macdSlow = Math.max(chart.macdFast + 1, Number.isFinite(ms) ? ms : 26);
    chart.macdSignal = Math.max(1, Number.isFinite(msi) ? msi : 9);
    chart._indDirty = true;
    drawChart(chart);
    closePanel();
  });
  const indToggle = ()=>{
    chart._indDirty = true;
    drawChart(chart);
  };
  chart.indEmaEl?.addEventListener('change', indToggle);
  chart.indSmaEl?.addEventListener('change', indToggle);
  chart.indVwapEl?.addEventListener('change', indToggle);
  chart.indMacdEl?.addEventListener('change', indToggle);

  return chart;
}

async function loadMoreHistory(chart, bars=400){
  if (!chart || chart.loadingMore || !chart.canLoadMore) return;
  if (!chart.candles.length) return;
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  const oldest = Number(chart.candles[0]?.t);
  if (!Number.isFinite(oldest)) return;
  chart.loadingMore = true;
  try {
    const end = oldest - 1; // strictly before current oldest (avoid dup)
    const resp = await fetch(`/api/candles_window?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&tf=${encodeURIComponent(chart.tf)}&end_ts_ns=${encodeURIComponent(end)}&bars=${encodeURIComponent(bars)}`);
    const data = await resp.json();
    if (!resp.ok) return;
    const newCandles = (data.candles || []).filter(c=>c && Number.isFinite(c.t));
    if (!newCandles.length) { chart.canLoadMore = false; return; }
    // prepend without duplicating timestamps
    const existing = new Set(chart.candles.map(c=>c.t));
    const toAdd = newCandles.filter(c=>!existing.has(c.t));
    if (!toAdd.length) { chart.canLoadMore = false; return; }
    toAdd.sort((a,b)=>a.t-b.t);
    chart.candles = toAdd.concat(chart.candles);
    chart._tvNeedsSetData = true;
    drawChart(chart);
  } finally {
    chart.loadingMore = false;
  }
}

function drawChart(chart){
  // Lightweight Charts renderer: keep the name so the existing replay wiring stays simple.
  if (!chart?.tv || !chart?.candleSeries) return;
  if (chart._tvNeedsSetData) {
    chart._tvNeedsSetData = false;
    tvSetData(chart);
  } else {
    tvUpdateLast(chart);
  }
  // indicators update (only uses past/current candles -> no future leak)
  tvRenderIndicators(chart);
}

function upsertCandle(chart, c){
  if (!chart || !c || !Number.isFinite(c.t)) return;
  // DO NOT leak future OHLC (applies to EVERY timeframe, 1s included):
  // - buffer candles until they are fully complete relative to playheadNs
  // - never overwrite the current live bucket candle (built from tape trades)
  {
    const tfn = tfNs(chart.tf);
    if (chart.liveBucket != null && c.t === chart.liveBucket) return;
    if (playheadNs != null && (Number(c.t) + tfn) > Number(playheadNs)) {
      chart.pendingCandles?.set?.(Number(c.t), c);
      return;
    }
  }
  const prevLastT = chart.candles.length ? Number(chart.candles[chart.candles.length-1].t) : null;
  _upsertCandleRaw(chart, c);
  const newLastT = chart.candles.length ? Number(chart.candles[chart.candles.length-1].t) : null;
  // If this candle isn't the newest bar, we need a full setData() (Lightweight Charts can't insert in the middle via update()).
  if (newLastT == null || Number(c.t) !== newLastT || (prevLastT != null && newLastT < prevLastT)) {
    chart._tvNeedsSetData = true;
  }
  // Coalesce draws to once per animation frame: during candle bursts (especially with gap-filled
  // 1s bars + multiplexed stream) this avoids a full chart redraw on every single message.
  _scheduleRedraw(chart);
}

// ---------------- Practice sessions, blind days, next-setup ----------------
//
// A practice session is one sitting: every fill/load/tag is journaled server-side
// (practicesessions/<id>/events.jsonl) so results survive refreshes; ending it returns combined
// stats across every ticker traded, plus a comparison against the bot's detected setups.
// A blind day is a server-picked random session behind an alias symbol and a shifted clock:
// this page never receives the real ticker or date.

const PRACTICE_TAGS = ['micro-pb','new-high','hod-break','vwap','dip-buy','abcd','fomo','chase'];
let practiceSession = null;      // {id, startedAt}
let blindMode = false;
let blindAlias = null;
let showMyTradeMarkers = true;
let practiceFillsPosted = 0;
let practiceLastSummary = null;

function _practicePost(events){
  if (!practiceSession || !Array.isArray(events) || !events.length) return;
  try {
    fetch('/api/practice/event', {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      keepalive: true, // a fill right before a tab close must still reach the journal
      body: JSON.stringify({session: practiceSession.id, events}),
    }).catch(()=>{});
  } catch {}
}

function _practicePostFill(fill){
  if (!practiceSession || !fill) return;
  practiceFillsPosted += 1;
  _practicePost([{
    type: 'fill',
    ts_ns: (fill.ts_ns == null) ? null : Number(fill.ts_ns),
    symbol: fill.symbol,
    side: fill.side,
    qty: fill.qty,
    price: fill.price,
    fee: fill.fee,
    realized: fill.realized,
    order_id: fill.orderId,
    blind: !!blindMode,
  }]);
  try { renderPracticeWindow(); } catch {}
}

async function startPracticeSession(){
  if (practiceSession) return practiceSession;
  const resp = await fetch('/api/practice/start', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}',
  });
  const data = await resp.json().catch(()=>null);
  if (!resp.ok || !data?.session_id){
    setErr(`Practice session failed to start: ${data?.detail ?? resp.status}`);
    return null;
  }
  practiceSession = {id: data.session_id, startedAt: Date.now()};
  practiceFillsPosted = 0;
  practiceLastSummary = null;
  // Record whatever is already on screen so the journal knows which day the first fills belong to.
  const sym = $('symbol')?.value?.trim?.();
  const day = $('day')?.value?.trim?.();
  if (sym && day) _practicePost([{type: 'load', symbol: sym, day, blind: !!blindMode}]);
  setStatus(`Practice session started (${practiceSession.id})`);
  renderPracticeWindow();
  return practiceSession;
}

async function endPracticeSession(){
  if (!practiceSession) return;
  const sid = practiceSession.id;
  setStatus('Ending practice session…');
  const resp = await fetch('/api/practice/end', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({session: sid}),
  });
  const data = await resp.json().catch(()=>null);
  if (!resp.ok || !data){
    setErr(`Practice end failed: ${data?.detail ?? resp.status}`);
    return;
  }
  practiceSession = null;
  practiceLastSummary = data;
  setStatus(`Practice session ${sid} ended`);
  if (blindMode) await exitBlindDay(false); // summary already contains the reveal
  renderPracticeWindow();
  try { spawnWindowInPage('practice'); } catch {}
}

function _fmtUsd(v){
  if (v == null || !Number.isFinite(Number(v))) return '—';
  const n = Number(v);
  const cls = n > 0 ? 'posUp' : (n < 0 ? 'posDn' : '');
  return `<span class="${cls}">${n.toFixed(2)}</span>`;
}

function _equitySparkline(curve){
  const vals = (curve || []).map(Number).filter(Number.isFinite);
  if (vals.length < 2) return '';
  const lo = Math.min(0, ...vals), hi = Math.max(0, ...vals);
  const span = Math.max(1e-9, hi - lo);
  const w = 320, h = 48;
  const pts = vals.map((v, i)=>
    `${(i / (vals.length - 1) * w).toFixed(1)},${(h - ((v - lo) / span) * h).toFixed(1)}`
  ).join(' ');
  const zeroY = (h - ((0 - lo) / span) * h).toFixed(1);
  const last = vals[vals.length - 1];
  return `<svg width="${w}" height="${h}" style="display:block; margin:6px 0;">
    <line x1="0" y1="${zeroY}" x2="${w}" y2="${zeroY}" stroke="rgba(140,150,165,0.4)" stroke-dasharray="3,3"/>
    <polyline points="${pts}" fill="none" stroke="${last >= 0 ? '#26a69a' : '#ef5350'}" stroke-width="2"/>
  </svg>`;
}

function _renderPracticeSummary(s){
  if (!s || !s.totals) return '<div class="hint">No summary yet.</div>';
  const t = s.totals, d = s.discipline || {};
  const rows = [];
  rows.push(`<div style="font-weight:900; color:var(--fg); margin-bottom:4px;">Session result</div>`);
  rows.push(`<table class="posTable"><tbody>`);
  const kv = (k, v)=>`<tr><td style="color:var(--muted);">${k}</td><td>${v}</td></tr>`;
  rows.push(kv('Net P&amp;L', _fmtUsd(t.net)));
  rows.push(kv('Trades (closed)', `${t.trades ?? 0} (${t.closed ?? 0})`));
  rows.push(kv('Win rate', t.win_rate == null ? '—' : `${(t.win_rate * 100).toFixed(0)}% (${t.wins}W / ${t.losses}L / ${t.scratches}S)`));
  rows.push(kv('Profit factor', t.profit_factor ?? '—'));
  rows.push(kv('Avg win / avg loss', `${t.avg_win ?? '—'} / ${t.avg_loss ?? '—'}`));
  rows.push(kv('Largest win / loss', `${t.largest_win ?? '—'} / ${t.largest_loss ?? '—'}`));
  rows.push(kv('Fees', t.fees ?? '—'));
  rows.push(kv('Revenge trades', d.revenge_trades ?? 0));
  rows.push(kv('Avg hold win / loss', `${d.avg_hold_win_s ?? '—'}s / ${d.avg_hold_loss_s ?? '—'}s`));
  rows.push(kv('Max consecutive losses', d.max_consecutive_losses ?? 0));
  if (t.open_at_end) rows.push(kv('Open at end', `<span class="posDn">${t.open_at_end} trade(s) never closed</span>`));
  rows.push(`</tbody></table>`);
  rows.push(_equitySparkline(s.equity_curve));

  const reveals = s.blind_reveals || [];
  if (reveals.length){
    rows.push(`<div style="font-weight:900; color:var(--warn); margin:8px 0 4px;">Blind reveal</div>`);
    for (const r of reveals){
      rows.push(`<div class="hint">${_escHtml(r.alias)} was <b>${_escHtml(r.symbol)}</b> on ${_escHtml(r.day)}</div>`);
    }
  }

  const perSym = s.per_symbol || {};
  const symKeys = Object.keys(perSym);
  if (symKeys.length > 1){
    rows.push(`<div style="font-weight:900; color:var(--fg); margin:8px 0 4px;">Per symbol</div>`);
    rows.push(`<table class="posTable"><thead><tr><th>Sym</th><th>Trades</th><th>Win%</th><th>Net</th></tr></thead><tbody>`);
    for (const k of symKeys){
      const a = perSym[k];
      rows.push(`<tr><td>${_escHtml(k)}</td><td>${a.trades}</td><td>${a.win_rate == null ? '—' : (a.win_rate*100).toFixed(0)+'%'}</td><td>${_fmtUsd(a.net)}</td></tr>`);
    }
    rows.push(`</tbody></table>`);
  }

  const perTag = s.per_tag || {};
  const tagKeys = Object.keys(perTag);
  if (tagKeys.length){
    rows.push(`<div style="font-weight:900; color:var(--fg); margin:8px 0 4px;">Per setup tag</div>`);
    rows.push(`<table class="posTable"><thead><tr><th>Tag</th><th>Trades</th><th>Win%</th><th>Net</th></tr></thead><tbody>`);
    for (const k of tagKeys){
      const a = perTag[k];
      rows.push(`<tr><td>${_escHtml(k)}</td><td>${a.trades}</td><td>${a.win_rate == null ? '—' : (a.win_rate*100).toFixed(0)+'%'}</td><td>${_fmtUsd(a.net)}</td></tr>`);
    }
    rows.push(`</tbody></table>`);
  }

  const coach = s.coach || [];
  if (coach.length){
    rows.push(`<div style="font-weight:900; color:var(--fg); margin:8px 0 4px;">Coach (vs bot setups)</div>`);
    for (const c of coach){
      const delay = (c.avg_entry_delay_s == null) ? '' : `, avg entry ${c.avg_entry_delay_s >= 0 ? '+' : ''}${c.avg_entry_delay_s}s vs trigger`;
      rows.push(`<div class="hint">${_escHtml(c.symbol)} ${_escHtml(c.day)}: took ${c.setups_taken}/${c.setups_detected} detected setups, ${c.off_script_entries} off-script entr${c.off_script_entries === 1 ? 'y' : 'ies'}${delay}</div>`);
    }
  }
  return rows.join('');
}

function makePracticeHtml(){
  const tagBtns = PRACTICE_TAGS.map(t=>`<button class="wbtn pracTag" data-tag="${t}">${t}</button>`).join('');
  return `
    <div style="display:flex; flex-direction:column; gap:8px; height:100%; min-height:0; overflow:auto;">
      <div style="display:flex; align-items:center; gap:8px; flex-wrap:wrap;">
        <button class="wbtn" id="prac-start">Start Session</button>
        <button class="wbtn" id="prac-end">End Session</button>
        <div class="hint" id="prac-status"></div>
      </div>
      <div style="display:flex; align-items:center; gap:8px; flex-wrap:wrap;">
        <label class="hint" style="display:flex; align-items:center; gap:6px;">
          <input type="checkbox" id="prac-show-mine" checked/> My trades on charts
        </label>
        <div class="hint" id="prac-live"></div>
      </div>
      <div>
        <div class="hint" style="font-weight:800; margin-bottom:4px;">Tag last trade</div>
        <div style="display:flex; flex-wrap:wrap; gap:6px;">${tagBtns}</div>
        <div style="display:flex; gap:6px; margin-top:6px;">
          <input id="prac-tag-custom" class="num" placeholder="custom tag" style="width:140px;"/>
          <button class="wbtn" id="prac-tag-apply">Tag</button>
        </div>
      </div>
      <div id="prac-summary" style="flex:1 1 auto; min-height:0; overflow:auto;"></div>
    </div>
  `;
}

function renderPracticeWindow(){
  const status = $('prac-status');
  const live = $('prac-live');
  const summary = $('prac-summary');
  const startBtn = $('prac-start');
  const endBtn = $('prac-end');
  if (!status) return;
  if (practiceSession){
    const mins = Math.floor((Date.now() - practiceSession.startedAt) / 60000);
    status.textContent = `${practiceSession.id} · ${mins}m${blindMode ? ' · BLIND ' + (blindAlias || '') : ''}`;
  } else {
    status.textContent = 'No active session';
  }
  if (startBtn) startBtn.disabled = !!practiceSession;
  if (endBtn) endBtn.disabled = !practiceSession;
  if (live){
    const realized = (typeof _dayRealizedTotal === 'function') ? _dayRealizedTotal() : 0;
    live.innerHTML = practiceSession
      ? `Fills: ${practiceFillsPosted} · Realized: ${_hidePnl() ? '•••' : _fmtUsd(realized)}`
      : '';
  }
  if (summary) summary.innerHTML = practiceLastSummary ? _renderPracticeSummary(practiceLastSummary) : '';
}

function _applyPracticeTag(tag){
  const t = String(tag || '').trim().slice(0, 40);
  if (!t) return;
  if (!practiceSession){ setErr('Start a practice session before tagging.'); return; }
  const lastFill = fills.length ? fills[fills.length - 1] : null;
  if (!lastFill){ setErr('No fills to tag yet.'); return; }
  _practicePost([{type: 'tag', ts_ns: Number(lastFill.ts_ns), symbol: lastFill.symbol, tag: t}]);
  setStatus(`Tagged last trade: ${t}`);
}

function initPracticeWindow(){
  $('prac-start')?.addEventListener('click', (e)=>{ e.preventDefault(); startPracticeSession(); });
  $('prac-end')?.addEventListener('click', (e)=>{ e.preventDefault(); endPracticeSession(); });
  document.querySelectorAll('.pracTag').forEach(b=>{
    b.addEventListener('click', (e)=>{ e.preventDefault(); _applyPracticeTag(b.getAttribute('data-tag')); });
  });
  $('prac-tag-apply')?.addEventListener('click', (e)=>{
    e.preventDefault();
    _applyPracticeTag($('prac-tag-custom')?.value);
    const inp = $('prac-tag-custom');
    if (inp) inp.value = '';
  });
  const mine = $('prac-show-mine');
  mine?.addEventListener('change', ()=>{
    showMyTradeMarkers = !!mine.checked;
    try { refreshBotMarkers(); } catch {}
  });
  renderPracticeWindow();
}

// ---------------- Blind mode ----------------
//
// The inputs get locked while blind, and Load/Skip-to-End are disabled: with only Play, Pause and
// Next Setup available the replay clock can only move FORWARD, so a bad entry cannot be quietly
// rewound and untaken. (The server would honor a rewind; the lockout is the training discipline.)

function _setBlindUiLocks(on){
  for (const id of ['symbol', 'day', 'tsTime']){
    const el = $(id);
    if (el) el.readOnly = on;
  }
  const cat = $('catalog'); if (cat) cat.disabled = on;
  for (const id of ['skip-end', 'load']){
    const el = $(id);
    if (el) el.disabled = on;
  }
  const b = $('blind-day');
  if (b) b.textContent = on ? 'Exit Blind' : 'Blind Day';
  const tl = $('timeline'); if (tl) tl.title = on ? 'Blind mode: drag forward only' : '';
  _syncPlayBtn();
}

async function startBlindDay(){
  stopStream();
  isPaused = true;
  _syncPlayBtn();
  setErr('');
  setStatus('Picking a blind day…');
  const resp = await fetch('/api/blind/start', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}',
  });
  const data = await resp.json().catch(()=>null);
  if (!resp.ok || !data?.alias){
    setErr(`Blind start failed: ${data?.detail ?? resp.status}`);
    setStatus('');
    return;
  }
  blindMode = true;
  blindAlias = data.alias;
  $('symbol').value = data.alias;
  $('day').value = data.day;
  $('ts').value = data.ts;
  _setBlindUiLocks(true);
  if (!practiceSession) await startPracticeSession();
  await doLoad(true);
  setStatus(`Blind day loaded as ${data.alias}. Play when ready.`);
  renderPracticeWindow();
}

async function exitBlindDay(reveal = true){
  if (reveal && blindAlias){
    try {
      const resp = await fetch('/api/blind/reveal', {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({alias: blindAlias}),
      });
      const data = await resp.json().catch(()=>null);
      if (resp.ok && data?.symbol) setStatus(`Blind reveal: ${blindAlias} was ${data.symbol} on ${data.day}`);
    } catch {}
  }
  blindMode = false;
  blindAlias = null;
  _setBlindUiLocks(false);
  renderPracticeWindow();
}

// ---------------- Next setup (skip dead time between detected setups) ----------------

const NEXT_SETUP_LEAD_NS = 90e9; // land ~90s early: enough context to read the tape, not to idle

async function doNextSetup(){
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  const after = (playheadNs ?? loadedStartNs);
  if (!symbol || !day || after == null){ setErr('Load a session before jumping to the next setup.'); return; }
  const wasPlaying = !isPaused;
  setStatus('Finding next setup…');
  const resp = await fetch(
    `/api/next_setup?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&after_ts_ns=${encodeURIComponent(after)}`
  );
  const data = await resp.json().catch(()=>null);
  if (!resp.ok || !data){
    setErr(`Next setup failed: ${data?.detail ?? resp.status}`);
    setStatus('');
    return;
  }
  if (!data.found){
    setStatus(data.detail || 'No more setups detected after this point.');
    return;
  }
  // Never land past the setup, and never rewind (the candidate is strictly after `after`).
  const target = Math.max(Number(after), Number(data.ts_ns) - NEXT_SETUP_LEAD_NS);
  stopStream();
  isPaused = true;
  _syncPlayBtn();
  $('ts').value = nsToEt(target);
  await doLoad(true);
  const inS = Math.max(0, Math.round((Number(data.ts_ns) - target) / 1e9));
  setStatus(`Next setup (${data.detector ?? 'setup'}${data.grade ? ', ' + data.grade : ''}) in ~${inS}s · ${data.remaining} left`);
  if (wasPlaying) await doPlay(true);
}

// ---------------- Skill drills ----------------
//
// A drill is a short blind replay the server built around one moment a skill needs (a breakout
// that stalls, a stop that gets hit, an algo pop...). This page gets the alias, the blind clock,
// a briefing, alert times and checkpoint times -- never the labels or how the moment ends. The
// replay pauses at each checkpoint for an answer; Finish posts fills, declared plans and answers
// and gets back the grade plus the reveal.

let drill = null;        // {id, view, shown:Set, done:Set, answers:{}, plans:[], pausedCp, ending, finished, report}
let drillSkills = null;  // /api/drills/skills payload
let drillHistory = [];

/**
 * The checkpoint to stop for at playhead `ns`, or null. The stream lands up to a flush past where
 * it was stopped (~0.4s of wall time, so seconds of replay at 10x), so it stops early by more
 * than that and the caller then steps forward to exactly the checkpoint.
 */
function _drillNextCheckpoint(view, done, ns, speed){
  const cps = (view && view.checkpoints) || [];
  const margin = Math.max(1.5e9, 0.6e9 * Math.max(1, Number(speed) || 1));
  for (const cp of cps){
    if (done.has(cp.id)) continue;
    return (Number(ns) >= Number(cp.ts_ns) - margin) ? cp : null;
  }
  return null;
}

/** Alerts whose time has come and that have not been shown yet. */
function _drillDueAlerts(view, shown, ns){
  return ((view && view.alerts) || []).filter(a => !shown.has(a.id) && Number(ns) >= Number(a.ts_ns));
}

/**
 * Where Skip Ahead lands: shortly before the NEXT pause or alert (never past one, never backwards).
 * Null = that next moment is already close.
 */
function _drillSkipTarget(view, done, shown, ns){
  const cur = Number(ns);
  const marks = [];
  for (const cp of (view.checkpoints || [])) if (!done.has(cp.id)) marks.push(Number(cp.ts_ns) - 20e9);
  for (const a of (view.alerts || [])) if (!shown.has(a.id)) marks.push(Number(a.ts_ns) - 30e9);
  if (marks.length){
    const next = Math.min(...marks);
    return next > cur + 1e9 ? next : null;
  }
  // A finished quiz has nothing left to see; a trade drill's remaining time is the trade itself.
  const pending = (view.checkpoints || []).some(cp => !done.has(cp.id));
  const end = Number(view.end_ts_ns) - 5e9;
  return (view.mode === 'quiz' && !pending && end > cur + 1e9) ? end : null;
}

/** Declared plans plus every resting sell-stop on the drill's symbol (a stop order is a declared stop). */
function _drillCollectPlans(declared, orderList, alias){
  const out = (declared || []).map(p => ({...p}));
  const sym = String(alias || '').toUpperCase();
  for (const o of (orderList || [])){
    if (!o || String(o.symbol).toUpperCase() !== sym) continue;
    if (String(o.side).toUpperCase() !== 'SELL') continue;
    if (o.type !== 'STOP' && o.type !== 'STOPLMT') continue;
    const stop = Number(o.stopPx);
    const ts = Number(o.ts_intent_ns);
    if (!Number.isFinite(stop) || stop <= 0 || !Number.isFinite(ts) || ts <= 0) continue;
    out.push({ts_ns: ts, stop, source: 'order'});
  }
  return out.sort((a, b) => a.ts_ns - b.ts_ns);
}

function _drillCollectFills(allFills, alias){
  const sym = String(alias || '').toUpperCase();
  return (allFills || [])
    .filter(f => String(f.symbol).toUpperCase() === sym)
    .map(f => ({ts_ns: Number(f.ts_ns), side: f.side, qty: Number(f.qty), price: Number(f.price), fee: Number(f.fee || 0)}));
}

function _drillToast(text){
  let el = $('drill-toast');
  if (!el){
    el = document.createElement('div');
    el.id = 'drill-toast';
    el.style.cssText = 'position:fixed; top:56px; left:50%; transform:translateX(-50%); z-index:100000; max-width:640px;'
      + ' background:rgba(20,26,36,0.97); border:1px solid var(--warn, #f0b429); color:var(--fg, #e6e6e6);'
      + ' padding:10px 14px; border-radius:8px; font-weight:700; box-shadow:0 6px 24px rgba(0,0,0,0.5); display:none;';
    el.addEventListener('click', ()=>{ el.style.display = 'none'; });
    document.body.appendChild(el);
  }
  el.textContent = text;
  el.style.display = 'block';
  clearTimeout(_drillToast._t);
  _drillToast._t = setTimeout(()=>{ el.style.display = 'none'; }, 12000);
}

function drillOnPlayhead(ns){
  if (!drill || drill.finished || drill.ending) return;
  const v = drill.view;
  if (blindAlias !== v.alias) return;
  if (drill.pausedCp){
    // Play pressed without answering: the checkpoint counts as skipped.
    if (!isPaused){ drill.done.add(drill.pausedCp); drill.pausedCp = null; renderDrillWindow(); }
    return;
  }
  const due = _drillDueAlerts(v, drill.shown, ns);
  for (const a of due){
    drill.shown.add(a.id);
    _drillToast(a.text);
  }
  if (due.length) renderDrillWindow();
  const cp = _drillNextCheckpoint(v, drill.done, ns, $('speed')?.value);
  if (cp){
    drill.pausedCp = cp.id;
    setTimeout(async ()=>{
      doPause();
      // Forward to the checkpoint's own second (never past it): the question is about that moment.
      const at = Math.floor(Number(cp.ts_ns) / 1e9) * 1e9;
      if (Number(playheadNs ?? 0) < at) await jumpToNs(at);
      setStatus('Drill checkpoint: answer in the Drills window');
      try { spawnWindowInPage('drills'); } catch {}
      renderDrillWindow();
    }, 0);
    return;
  }
  if (Number(ns) >= Number(v.end_ts_ns)){
    drill.ending = true;
    setTimeout(async ()=>{ doPause(); await finishDrill(); }, 0);
  }
}

async function loadDrillSkills(){
  try {
    const [s, h] = await Promise.all([
      fetch('/api/drills/skills').then(r => r.ok ? r.json() : null),
      fetch('/api/drills/history?limit=12').then(r => r.ok ? r.json() : null),
    ]);
    if (s) drillSkills = s;
    if (h) drillHistory = h.drills || [];
  } catch {}
  const sel = $('drill-skill');
  if (sel && drillSkills){
    const cur = sel.value;
    sel.innerHTML = drillSkills.skills.map(sk => {
      const stat = sk.attempts ? ` · ${sk.attempts}x, avg ${sk.recent_avg}` : ' · new';
      return `<option value="${_escHtml(sk.id)}">${_escHtml(sk.name)}${_escHtml(stat)}</option>`;
    }).join('');
    if (cur) sel.value = cur;
    const d = drillSkills.defaults || {};
    for (const [id, key] of [['drill-size', 'base_size'], ['drill-bailout', 'bailout_s'], ['drill-maxloss', 'max_loss']]){
      const el = $(id);
      if (el && !el.value && d[key] != null) el.value = String(d[key]);
    }
  }
  renderDrillWindow();
}

async function startDrill(skill){
  if (drill && !drill.finished && !confirm('Abandon the current drill? It will not be graded.')) return;
  if (blindMode) await exitBlindDay(!drill);
  drill = null;
  stopStream();
  isPaused = true;
  _syncPlayBtn();
  setErr('');
  setStatus('Building drill… (first runs mine new sessions, a few seconds)');
  renderDrillWindow('Building drill…');
  const params = {
    base_size: Number($('drill-size')?.value) || undefined,
    bailout_s: Number($('drill-bailout')?.value) || undefined,
    max_loss: Number($('drill-maxloss')?.value) || undefined,
    ross_bailout: !!$('drill-ross-bailout')?.checked,
  };
  const resp = await fetch('/api/drills/start', {
    method: 'POST', headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({skill, params}),
  });
  const data = await resp.json().catch(()=>null);
  if (!resp.ok || !data?.alias){
    setErr(`Drill failed to start: ${data?.detail ?? resp.status}`);
    setStatus('');
    renderDrillWindow();
    return;
  }
  drill = {
    id: data.drill_id, view: data, shown: new Set(), done: new Set(), answers: {}, plans: [],
    pausedCp: null, ending: false, finished: false, report: null,
  };
  blindMode = true;
  blindAlias = data.alias;
  $('symbol').value = data.alias;
  $('day').value = data.day;
  $('ts').value = data.ts;
  _setBlindUiLocks(true);
  await doLoad(true);
  renderDrillWindow();
  setStatus(`Drill ready${data.random ? ' (random)' : ''}: ${data.name}. Read the briefing, then Play.`);
}

async function finishDrill(){
  if (!drill || drill.finished) return;
  stopStream();
  isPaused = true;
  _syncPlayBtn();
  const alias = drill.view.alias;
  const body = {
    drill_id: drill.id,
    fills: _drillCollectFills(fills, alias),
    plans: _drillCollectPlans(drill.plans, Array.from(orders.values()), alias),
    answers: drill.answers,
  };
  setStatus('Grading drill…');
  const resp = await fetch('/api/drills/finish', {
    method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body),
  });
  const data = await resp.json().catch(()=>null);
  if (!resp.ok || !data){
    drill.ending = false;
    setErr(`Drill grading failed: ${data?.detail ?? resp.status}`);
    return;
  }
  drill.finished = true;
  drill.report = data;
  if (blindMode) await exitBlindDay(false); // the report carries the reveal
  setStatus(data.headline || 'Drill graded');
  try { spawnWindowInPage('drills'); } catch {}
  await loadDrillSkills();
}

function _drillDeclarePlan(){
  if (!drill || drill.finished) return;
  const num = id => { const v = Number($(id)?.value); return Number.isFinite(v) && v > 0 ? v : null; };
  const p = {
    ts_ns: Number(playheadNs ?? loadedStartNs),
    stop: num('drill-plan-stop'),
    target: num('drill-plan-target'),
    grade: $('drill-plan-grade')?.value || null,
  };
  if (p.stop == null && p.target == null){ setErr('Plan: enter a stop and/or a target.'); return; }
  drill.plans.push(p);
  setStatus(`Plan declared: stop ${p.stop ?? '—'} · target ${p.target ?? '—'}${p.grade ? ' · ' + p.grade : ''}`);
  renderDrillWindow();
}

function _drillSubmitCheckpoint(){
  if (!drill || !drill.pausedCp) return;
  const cp = drill.view.checkpoints.find(c => c.id === drill.pausedCp);
  if (!cp) return;
  const single = document.querySelector('input[name="drill-cp-single"]:checked');
  if (cp.choices.single && !single){ setErr('Pick an answer first (or press Play to skip it).'); return; }
  const multi = Array.from(document.querySelectorAll('input.drillCpMulti:checked')).map(el => el.value);
  drill.answers[cp.id] = {choice: single ? single.value : null, multi};
  drill.done.add(cp.id);
  drill.pausedCp = null;
  setErr('');
  renderDrillWindow();
  doPlay(true);
}

async function _drillSkipAhead(){
  if (!drill || drill.finished) return;
  const cur = playheadNs ?? loadedStartNs;
  const t = _drillSkipTarget(drill.view, drill.done, drill.shown, cur);
  if (t == null){ setStatus('Nothing to skip to: the next moment is close.'); return; }
  await jumpToNs(t);
}

function _drillBriefHtml(v){
  const b = v.briefing || {};
  const rules = (b.rules || []).map(r => `<li>${_escHtml(r)}</li>`).join('');
  const why = (b.why || []).map(q => `<li>${_escHtml(q)}</li>`).join('');
  const ctx = b.context
    ? `<div style="border-left:3px solid var(--warn); padding:6px 8px; margin:6px 0; background:rgba(240,180,41,0.08);">${_escHtml(b.context)}</div>`
    : '';
  const mins = Math.round((Number(v.end_ts_ns) - Number(v.start_ts_ns)) / 60e9);
  return `
    <div style="font-weight:900; color:var(--fg); font-size:14px;">${_escHtml(b.title || v.name)}</div>
    <div class="hint">${_escHtml(v.alias)} · ~${mins} min of replay · ${v.checkpoints.length ? v.checkpoints.length + ' pauses' : 'trade it'}</div>
    ${ctx}
    <div style="margin:6px 0; color:var(--fg);">${_escHtml(b.task || '')}</div>
    <ul class="hint" style="margin:4px 0 4px 18px; padding:0;">${rules}</ul>
    <details class="hint"><summary>Why this drill (journal)</summary><ul style="margin:4px 0 4px 18px; padding:0;">${why}</ul></details>`;
}

function _drillPlanHtml(){
  const rows = drill.plans.map(p =>
    `<div class="hint">${_escHtml(nsToEtHms(p.ts_ns))}: stop ${_escHtml(p.stop ?? '—')} · target ${_escHtml(p.target ?? '—')}${p.grade ? ' · ' + _escHtml(p.grade) : ''}</div>`
  ).join('');
  return `
    <div style="font-weight:800; color:var(--fg); margin-top:6px;">Plan card</div>
    <div style="display:flex; gap:6px; flex-wrap:wrap; align-items:center;" class="hint">
      <label>Stop <input id="drill-plan-stop" class="num" style="width:72px;"/></label>
      <label>Target <input id="drill-plan-target" class="num" style="width:72px;"/></label>
      <label>Grade <select id="drill-plan-grade"><option value="">—</option><option>A+</option><option>B</option><option>C</option><option>D</option></select></label>
      <button class="wbtn" id="drill-plan-declare">Declare</button>
    </div>
    <div class="hint">A resting sell-stop order on the drill symbol also counts as a declared stop.</div>
    ${rows}`;
}

function _drillCheckpointHtml(cp){
  const idx = drill.view.checkpoints.findIndex(c => c.id === cp.id) + 1;
  const single = (cp.choices.single || []).map(c =>
    `<label style="display:inline-flex; gap:4px; margin-right:10px;"><input type="radio" name="drill-cp-single" value="${_escHtml(c.id)}"/>${_escHtml(c.label)}</label>`
  ).join('');
  const multi = (cp.choices.multi || []).map(c =>
    `<label style="display:flex; gap:4px;"><input type="checkbox" class="drillCpMulti" value="${_escHtml(c.id)}"/>${_escHtml(c.label)}</label>`
  ).join('');
  return `
    <div style="border:1px solid var(--warn); border-radius:6px; padding:8px; margin-top:6px;">
      <div style="font-weight:900; color:var(--warn);">Checkpoint ${idx} / ${drill.view.checkpoints.length}</div>
      <div style="margin:4px 0; color:var(--fg);">${_escHtml(cp.prompt)}</div>
      ${single ? `<div style="margin:4px 0;">${single}</div>` : ''}
      ${multi ? `<div class="hint" style="display:grid; grid-template-columns:1fr 1fr; gap:2px 10px; margin:4px 0;">${multi}</div>` : ''}
      <button class="wbtn primary" id="drill-cp-submit">Submit &amp; continue</button>
    </div>`;
}

function _drillReportHtml(r){
  const color = r.passed ? 'var(--up, #26a69a)' : 'var(--down, #ef5350)';
  const mark = ok => ok === true ? '✓' : (ok === false ? '✗' : '•');
  const items = (r.items || []).map(it =>
    `<div class="hint" style="color:${it.ok === false ? 'var(--down, #ef5350)' : (it.ok ? 'var(--fg)' : '')};">${mark(it.ok)} ${_escHtml(it.text)}</div>`
  ).join('');
  const cps = (r.checkpoints || []).map((c, i) => {
    const lines = [];
    if (c.your_choice != null) lines.push(`You: <b>${_escHtml(c.your_choice)}</b> · Rule: <b>${_escHtml(c.correct_choice)}</b>`);
    if (c.your_flags != null) lines.push(`You saw: ${_escHtml(c.your_flags)}<br/>Present: ${_escHtml(c.correct_flags)}`);
    const ex = (c.explain || []).map(e => `<li>${_escHtml(e)}</li>`).join('');
    return `
      <div style="border-top:1px solid rgba(140,150,165,0.25); padding-top:4px; margin-top:4px;">
        <div style="font-weight:800;">#${i + 1} · ${c.score}/100${c.answered ? '' : ' (skipped)'}</div>
        <div class="hint">${_escHtml(c.prompt)}</div>
        <div class="hint">${lines.join('<br/>')}</div>
        ${ex ? `<ul class="hint" style="margin:2px 0 2px 18px; padding:0;">${ex}</ul>` : ''}
        <div class="hint"><i>${_escHtml(c.outcome || '')}</i></div>
      </div>`;
  }).join('');
  const rv = r.reveal || {};
  return `
    <div style="font-weight:900; font-size:15px; color:${color};">${_escHtml(r.headline)}</div>
    <div class="hint" style="color:var(--warn);">${_escHtml(rv.alias)} was <b>${_escHtml(rv.symbol)}</b> on ${_escHtml(rv.day)} (from ${_escHtml(rv.start_et)} ET)${rv.bucket ? ' · scenario: ' + _escHtml(rv.bucket) : ''}</div>
    <div class="hint">Trades: ${r.trades} · P&amp;L ${_fmtUsd(r.net)} (reported, not graded)</div>
    <div style="margin-top:6px;">${items}</div>
    ${cps}
    <div class="hint" style="margin-top:6px;">The replay is unlocked: rewind to review the drill on the charts.</div>`;
}

function _drillHistoryHtml(){
  const skills = (drillSkills && drillSkills.skills) || [];
  const rows = skills.map(s =>
    `<tr><td>${_escHtml(s.name)}</td><td>${s.attempts}</td><td>${s.recent_avg ?? '—'}</td><td>${s.last_score ?? '—'}</td></tr>`
  ).join('');
  const recent = drillHistory.map(h =>
    `<div class="hint">${_escHtml(String(h.created_at || '').slice(0, 16).replace('T', ' '))} · ${_escHtml(h.name)} · <b style="color:${h.passed ? 'var(--up, #26a69a)' : 'var(--down, #ef5350)'};">${h.score}</b> · ${_escHtml(h.symbol)} ${_escHtml(h.day)}</div>`
  ).join('');
  return `
    <div style="font-weight:800; color:var(--fg); margin-top:8px;">Skills</div>
    <table class="posTable"><thead><tr><th>Skill</th><th>Runs</th><th>Avg (last 5)</th><th>Last</th></tr></thead><tbody>${rows}</tbody></table>
    <div class="hint">Random favors skills you have never drilled, then your lowest recent scores. Pass = ${drillSkills?.pass_score ?? 70}.</div>
    ${recent ? `<div style="font-weight:800; color:var(--fg); margin-top:8px;">Recent drills</div>${recent}` : ''}`;
}

function renderDrillWindow(busyText){
  const body = $('drill-body');
  if (!body) return;
  const finishBtn = $('drill-finish'), skipBtn = $('drill-skip');
  const active = !!(drill && !drill.finished);
  if (finishBtn) finishBtn.disabled = !active;
  if (skipBtn) skipBtn.disabled = !active || !!drill?.pausedCp;
  if (busyText){ body.innerHTML = `<div class="hint">${_escHtml(busyText)}</div>`; return; }
  const parts = [];
  if (drill && drill.finished && drill.report){
    parts.push(_drillReportHtml(drill.report));
    parts.push(_drillHistoryHtml());
  } else if (drill){
    parts.push(_drillBriefHtml(drill.view));
    const shown = drill.view.alerts.filter(a => drill.shown.has(a.id));
    for (const a of shown){
      parts.push(`<div class="hint" style="color:var(--warn); margin-top:4px;">${_escHtml(nsToEtHms(a.ts_ns))} · ${_escHtml(a.text)}</div>`);
    }
    if (drill.view.mode === 'trade') parts.push(_drillPlanHtml());
    const cp = drill.pausedCp && drill.view.checkpoints.find(c => c.id === drill.pausedCp);
    if (cp) parts.push(_drillCheckpointHtml(cp));
    const left = drill.view.checkpoints.filter(c => !drill.done.has(c.id)).length;
    parts.push(`<div class="hint" style="margin-top:6px;">Ends at ${_escHtml(nsToEtHms(drill.view.end_ts_ns))}${drill.view.checkpoints.length ? ' · ' + left + ' pause(s) left' : ''}. Finish early any time.</div>`);
  } else {
    parts.push('<div class="hint">Pick a skill and Start, or let Random choose. Each drill is a blind replay segment picked for that skill; the replay only moves forward until you finish.</div>');
    parts.push(_drillHistoryHtml());
  }
  body.innerHTML = parts.join('');
  $('drill-plan-declare')?.addEventListener('click', (e)=>{ e.preventDefault(); _drillDeclarePlan(); });
  $('drill-cp-submit')?.addEventListener('click', (e)=>{ e.preventDefault(); _drillSubmitCheckpoint(); });
}

function makeDrillsHtml(){
  return `
    <div style="display:flex; flex-direction:column; gap:6px; height:100%; min-height:0;">
      <div style="display:flex; align-items:center; gap:6px; flex-wrap:wrap;">
        <select id="drill-skill" style="max-width:240px;"></select>
        <button class="wbtn primary" id="drill-start">Start</button>
        <button class="wbtn" id="drill-random" title="Weighted toward skills you have not drilled or score lowest on">Random</button>
        <button class="wbtn" id="drill-finish" disabled>Finish &amp; grade</button>
        <button class="wbtn" id="drill-skip" disabled title="Jump forward to shortly before the next alert or pause">Skip ahead</button>
      </div>
      <div style="display:flex; align-items:center; gap:8px; flex-wrap:wrap;" class="hint">
        <label>Size <input id="drill-size" class="num" style="width:60px;"/></label>
        <label>Bailout s <input id="drill-bailout" class="num" style="width:40px;"/></label>
        <label>Max loss $ <input id="drill-maxloss" class="num" style="width:56px;"/></label>
        <label title="Ross drills: if your entry is not working within the bailout seconds, grade your exit on getting flat instead of on matching his exit"><input type="checkbox" id="drill-ross-bailout"/> Bailout timer on Ross drills</label>
      </div>
      <div id="drill-body" style="flex:1 1 auto; min-height:0; overflow:auto;"></div>
    </div>`;
}

function initDrillsWindow(){
  const rb = $('drill-ross-bailout');
  if (rb){
    try { rb.checked = localStorage.getItem('drillRossBailout') === '1'; } catch {}
    rb.addEventListener('change', ()=>{ try { localStorage.setItem('drillRossBailout', rb.checked ? '1' : '0'); } catch {} });
  }
  $('drill-start')?.addEventListener('click', (e)=>{ e.preventDefault(); startDrill($('drill-skill')?.value || 'random'); });
  $('drill-random')?.addEventListener('click', (e)=>{ e.preventDefault(); startDrill('random'); });
  $('drill-finish')?.addEventListener('click', (e)=>{
    e.preventDefault();
    if (!drill || drill.finished) return;
    const alias = drill.view.alias;
    const held = Number(positions.get(alias)?.shares || 0);
    const working = Array.from(orders.values()).filter(o => o.symbol === alias && o.status === 'open').length;
    if ((held || working) && !confirm(`You still hold ${held} shares and have ${working} working order(s). Grade now anyway?`)) return;
    finishDrill();
  });
  $('drill-skip')?.addEventListener('click', (e)=>{ e.preventDefault(); _drillSkipAhead(); });
  loadDrillSkills();
}

// ---------------- Replay wiring ----------------
// Monotonic token: a slow earlier response must never overwrite state written by a newer load.
let _snapshotLoadToken = 0;

async function loadSnapshot(){
  setErr('');
  setStatus('Loading snapshot…');
  const myToken = ++_snapshotLoadToken;
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  const ts = $('ts').value.trim();
  // IMPORTANT: reset per-symbol/session state so we don't seed charts with stale data.
  lastTrade = null;
  // Use 1s as the authoritative playhead bucket; each chart has its own TF selector.
  const resp = await fetch(`/api/snapshot?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&ts=${encodeURIComponent(ts)}&tf=1s`);
  // An unhandled server exception returns a plain-text body, so resp.json() rejects and the whole
  // load used to blow up as an uncaught promise error instead of showing the failure.
  const data = await resp.json().catch(()=>null);
  if (myToken !== _snapshotLoadToken) return null; // superseded by a newer load
  if (!resp.ok || !data){
    const detail = (data && data.detail) ? data.detail : `Failed to load snapshot (HTTP ${resp.status})`;
    setErr(typeof detail === 'string' ? detail : JSON.stringify(detail));
    setStatus('');
    return null;
  }
  currentBook = data.book;
  renderL2(currentBook);
  const tl = $('tapeList');
  if (tl) tl.innerHTML = '';
  // Set lastTrade from the snapshot payload (newest by ts_event) BEFORE we load chart snapshots.
  // (Tape rendering order can be newest-first and must not clobber lastTrade.)
  try {
    const trs = Array.isArray(data.trades) ? data.trades : [];
    let best = null;
    for (const tr of trs){
      if (!tr) continue;
      const t = Number(tr.ts_event);
      if (!Number.isFinite(t)) continue;
      if (!best || t > Number(best.ts_event)) best = tr;
    }
    lastTrade = best;
  } catch {
    lastTrade = null;
  }
  // Snapshot trades are in ascending time; prepend oldest->newest so newest ends up at top.
  try {
    const ts = Array.isArray(data.trades) ? data.trades : [];
    const copy = ts.slice();
    copy.reverse(); // newest-first for appendTapeBatch
    appendTapeBatch(copy);
  } catch {
    for (const tr of (data.trades || [])) appendTape(tr);
  }
  // Seed session-like quote stats from the snapshot candle window (best-effort).
  try {
    const cs = Array.isArray(data.candles) ? data.candles : [];
    if (cs.length) {
      const o = Number(cs[0]?.o);
      const hi = Math.max(...cs.map(c=>Number(c?.h)).filter(Number.isFinite));
      const lo = Math.min(...cs.map(c=>Number(c?.l)).filter(Number.isFinite));
      const pcl = (cs.length >= 2) ? Number(cs[cs.length-2]?.c) : Number(cs[0]?.o);
      sessionStats = {
        open: Number.isFinite(o) ? o : null,
        hi: Number.isFinite(hi) ? hi : null,
        lo: Number.isFinite(lo) ? lo : null,
        pcl: Number.isFinite(pcl) ? pcl : null,
      };
    } else {
      sessionStats = { open: null, hi: null, lo: null, pcl: null };
    }
  } catch {
    sessionStats = { open: null, hi: null, lo: null, pcl: null };
  }
  loadedStartNs = data.ts_effective;
  // Reset playhead + tape monotonic guard at snapshot time (prevents rewinds on resume).
  playheadNs = loadedStartNs;
  setNow(playheadNs || null);
  resetTapeMonotonic(playheadNs);
  // If user "rewound" by loading an earlier snapshot, prune trading state to match.
  try { resetTradingToTime(playheadNs); } catch {}
  // Revealed headlines must be pruned too. They were only ever appended, so after a rewind the
  // 3pm halt headline stayed on screen while the tape replayed the morning.
  try { resetNewsToTime(playheadNs); } catch {}
  // Pull the bot overlay for whatever session was just loaded. Deliberately not awaited:
  // the snapshot should render immediately and the markers can arrive a moment later.
  try { loadBotSession(); } catch {}
  // Ensure trading UI reflects the reset state (renderL2 no longer triggers these).
  try { renderPositions(); } catch {}
  try { renderOpenOrders(); } catch {}
  try { renderHistory(); } catch {}
  // Reload every chart concurrently, and isolate each one.
  //
  // This used to be a sequential `for (...) await loadChartSnapshot(ch)`. Two consequences: the
  // first chart that threw (a failed fetch, a non-JSON body, a null DOM node) aborted the loop, so
  // every chart after it silently kept the PREVIOUS time's candles while the book and tape moved to
  // the new one -- the "charts not synced" symptom. And because the whole thing rejected, the
  // rejection escaped through doLoad()'s un-awaited click handler as an uncaught promise error.
  const chartsAtStart = Array.from(charts.values());
  const results = await Promise.allSettled(chartsAtStart.map(ch => loadChartSnapshot(ch)));
  if (myToken !== _snapshotLoadToken) return null; // a newer load superseded us while awaiting
  results.forEach((r, i) => {
    if (r.status === 'rejected') {
      const ch = chartsAtStart[i];
      console.error(`chart ${ch?.id} failed to load`, r.reason);
      setErr(`Chart ${ch?.id ?? ''} failed to load: ${r.reason?.message ?? r.reason}`);
      _clearChartData(ch);
    }
  });
  // Seed higher-TF live candles using snapshot trades so initial H/L/C reflect "so far" (not future).
  // Only charts still registered are touched: one may have been closed while we were awaiting.
  for (const tr of (data.trades || [])) {
    for (const ch of charts.values()) {
      try {
        updateChartFromTrade(ch, Number(tr.ts_event), Number(tr.price), Number(tr.size));
      } catch (e) {
        console.error(`seeding live candle failed for ${ch?.id}`, e);
      }
    }
  }
  if (data.warning) setErr(String(data.warning));
  setStatus(`Ready (snapshot @ ${nsToEt(data.ts_effective)} ET)`);
  isPaused = true;
  // Warm the server-side cache (book/tape + all timeframes) in the background so the first Play
  // and any timeframe switch don't block on a multi-second parquet read. Fire-and-forget.
  try { warmCache(); } catch {}
  return data;
}

function warmCache(){
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  if (!symbol || !day) return;
  const tfs = encodeURIComponent('1s,10s,1m,5m');
  // Don't await: this only populates the cache; failures are non-fatal.
  fetch(`/api/warm?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&tfs=${tfs}`)
    .catch(()=>{});
}

function stopStream(){
  if (sseUnified){ try { sseUnified.close(); } catch {} sseUnified = null; }
  if (sseBookTape){ sseBookTape.close(); sseBookTape = null; }
  for (const ch of charts.values()){
    if (ch.sse){ ch.sse.close(); ch.sse = null; }
  }
  // Drop any SSE events that arrived but weren't flushed yet. Otherwise leftover book/trade
  // events from the stream we just closed get applied AFTER a pause/resume or a new snapshot
  // load (which resets the tape + monotonic guard), causing the book/tape/chart to desync.
  if (_replayFlush){ _cancelFrame(_replayFlush); _replayFlush = null; }
  _pendingEvents = [];
  _pendingMaxTs = null;
  _droppedEvents = 0;
}

// Single multiplexed replay stream: one EventSource carries book + trades + candles for every
// chart timeframe currently in use. Replaces the old fan-out of one stream per chart plus a
// separate book/tape stream (which made the server iterate the same day N times in parallel).
function _distinctChartTfs(){
  const set = new Set();
  for (const ch of charts.values()){
    if (ch && ch.tf) set.add(ch.tf);
  }
  if (set.size === 0) set.add('1s');
  return Array.from(set);
}

function startUnifiedStream(tsNs){
  setErr('');
  // Tear down any existing streams (including legacy per-chart ones) to avoid duplicate processing.
  stopStream();
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  const speed = $('speed').value;
  const tfs = _distinctChartTfs().join(',');
  setStatus(`Playing @ ${speed}x…`);
  sseUnified = new EventSource(`/api/stream?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&ts_ns=${encodeURIComponent(tsNs)}&speed=${encodeURIComponent(speed)}&what=all&tfs=${encodeURIComponent(tfs)}`);
  sseUnified.onmessage = (ev)=>{
    const msg = JSON.parse(ev.data);
    const handleOne = (m)=>{
      if (!m || !m.type) return;
      if (m.type === 'book'){
        _enqueueReplayEvent('b', m);
      } else if (m.type === 'trade'){
        try {
          const px = Number(m.price);
          if (Number.isFinite(px)) {
            if (sessionStats.open == null) sessionStats.open = px;
            sessionStats.hi = (sessionStats.hi == null) ? px : Math.max(sessionStats.hi, px);
            sessionStats.lo = (sessionStats.lo == null) ? px : Math.min(sessionStats.lo, px);
          }
        } catch {}
        _enqueueReplayEvent('t', m);
      } else if (m.type === 'candle'){
        // The server stamps ts_event with the bar's CLOSE, so a candle arriving here means the
        // replay clock has reached that moment. Advance the playhead before routing the bar,
        // otherwise upsertCandle sees a stale clock and needlessly defers it to pendingCandles.
        const closeTs = Number(m.ts_event);
        if (Number.isFinite(closeTs)) {
          _pendingMaxTs = (_pendingMaxTs == null) ? closeTs : Math.max(Number(_pendingMaxTs), closeTs);
          updatePlayhead(closeTs);
        }
        // Route to every chart matching this timeframe (charts may share a TF).
        const mtf = m.tf;
        for (const ch of charts.values()){
          if (ch.tf === mtf) upsertCandle(ch, m);
        }
      } else if (m.type === 'eos'){
        setStatus('Paused (end of data)');
        stopStream();
        isPaused = true;
        _syncPlayBtn();
      }
    };
    if (msg.type === 'batch' && Array.isArray(msg.items)){
      for (const it of msg.items) handleOne(it);
    } else {
      handleOne(msg);
    }
  };
  sseUnified.onerror = ()=>{
    setStatus('');
    setErr('Stream error (check server logs).');
    stopStream();
    isPaused = true;
    _syncPlayBtn();
  };
}

// Restart the unified stream from the current playhead (used when a chart's TF changes mid-play
// so the new timeframe gets included in the multiplexed candle set).
function restartUnifiedStream(){
  if (isPaused) return;
  const tsNs = (playheadNs != null) ? playheadNs : loadedStartNs;
  if (tsNs == null) return;
  startUnifiedStream(tsNs);
}

/**
 * Drop every bar a chart is holding.
 *
 * A failed reload used to leave the previous time's candles on screen while the book, tape and
 * playhead moved to the newly requested time, so the chart silently displayed one moment while the
 * rest of the UI displayed another. An empty chart is honest; a stale one is not.
 */
function _clearChartData(chart){
  if (!chart) return;
  chart.candles = [];
  chart.liveBucket = null;
  chart.pendingCandles?.clear?.();
  chart._tvNeedsSetData = true;
  chart._tvSeriesFirstT = null;
  chart._tvSeriesLastT = null;
  chart.canLoadMore = true;
  try { drawChart(chart); } catch { /* chart may be mid-teardown; nothing to draw */ }
}

async function loadChartSnapshot(chart){
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  const tsNs = (playheadNs != null) ? playheadNs : loadedStartNs;
  if (tsNs == null) return;
  const barsByTf = { '1s': 900, '10s': 1200, '1m': 1200, '5m': 1200 };
  const bars = barsByTf[chart.tf] || 900;
  const resp = await fetch(`/api/candles_window?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&tf=${encodeURIComponent(chart.tf)}&end_ts_ns=${encodeURIComponent(tsNs)}&bars=${encodeURIComponent(bars)}`);
  const data = await resp.json().catch(()=>null);
  if (!resp.ok || !data){
    const detail = (data && data.detail) ? data.detail : 'Failed to load chart';
    setErr(typeof detail === 'string' ? detail : JSON.stringify(detail));
    // Only fall back to 1s when this timeframe specifically has no data on disk. An out-of-range
    // seek fails identically on every timeframe, so downgrading there just destroys the user's
    // chosen timeframe (permanently, and independently per chart, which is how charts ended up
    // showing different timeframes from one another).
    const d = String(detail).toLowerCase();
    if (chart.tf !== '1s' && (
      d.includes('missing parquet') ||
      d.includes('no ohlcv') ||
      d.includes('ohlcv parquet is empty') ||
      d.includes('0 rows matched')
    )){
      chart.tf = '1s';
      const label = chart.win?.querySelector?.('.wlabel');
      if (label) label.textContent = `Chart (1s)`;
      return await loadChartSnapshot(chart);
    }
    _clearChartData(chart);
    return;
  }
  chart.pendingCandles?.clear?.();
  chart.canLoadMore = true;
  chart._fitNext = true;
  chart._tvSeriesFirstT = null;
  chart._tvSeriesLastT = null;
  chart.candles = [];
  const candles = (data.candles || []).filter(c=>c && Number.isFinite(c.t));
  candles.sort((a,b)=>a.t-b.t);
  for (const c of candles) _upsertCandleRaw(chart, c);
  console.debug(`[tv] snapshot ${chart.id} tf=${chart.tf} loaded=${chart.candles.length} end=${tsNs}`);

  // Replace the current in-progress bucket candle (which can contain "future" OHLC) with a live
  // candle updated from tape trades in real time. Applies to every timeframe, 1s included.
  if (playheadNs != null) {
    const tfn = tfNs(chart.tf);
    const liveBucket = Math.floor(Number(playheadNs) / tfn) * tfn;
    chart.liveBucket = liveBucket;
    // Remove any candle at liveBucket (if present) so we don't leak its precomputed H/L.
    let openPx = null;
    if (chart.candles.length && chart.candles[chart.candles.length-1].t === liveBucket) {
      const popped = chart.candles.pop();
      openPx = popped?.o ?? null;
    } else {
      // if it exists earlier in list
      const idx = chart.candles.findIndex(x=>x.t === liveBucket);
      if (idx >= 0) {
        openPx = chart.candles[idx]?.o ?? null;
        chart.candles.splice(idx, 1);
      }
    }
    // The server aggregates the tape from bucket open up to (not including) the playhead; the stream
    // resumes at the playhead, so updateChartFromTrade continues this bar without gaps or overlap.
    const lv = data.live;
    if (lv && Number(lv.t) === liveBucket && Number.isFinite(Number(lv.c))) {
      chart.candles.push({t: liveBucket, o: Number(lv.o), h: Number(lv.h), l: Number(lv.l), c: Number(lv.c), v: Number(lv.v) || 0});
    } else {
      const initPx = Number(lastTrade?.price ?? chart.candles[chart.candles.length-1]?.c ?? openPx);
      const o = Number.isFinite(openPx) ? openPx : (Number.isFinite(initPx) ? initPx : 0);
      const p = Number.isFinite(initPx) ? initPx : o;
      chart.candles.push({t: liveBucket, o, h: p, l: p, c: p, v: 0});
    }
  }
  chart._tvNeedsSetData = true;
  drawChart(chart);
  // Do not touch playhead here.
}

async function doLoad(shouldBroadcast=true){
  stopStream();
  const snap = await loadSnapshot();
  if (!snap) return;
  loadNews(); // fire-and-forget; news is optional and must not block replay
  // Journal which (displayed) symbol/day this sitting is on, so per-day stats can be built.
  try {
    if (practiceSession) {
      _practicePost([{type:'load', symbol:$('symbol').value.trim(), day:$('day').value.trim(), blind: !!blindMode}]);
    }
  } catch {}
  if (shouldBroadcast) {
    _broadcast({cmd:'load', symbol:$('symbol').value.trim(), day:$('day').value.trim(), ts:$('ts').value.trim(), speed:$('speed').value, playheadNs});
  }
  _syncPlayBtn();
  refreshTimelineBounds();
}

function _syncPlayBtn(){
  const b = $('play');
  if (!b) return;
  b.textContent = isPaused ? '▶ Play' : '❚❚ Pause';
  b.setAttribute('aria-label', isPaused ? 'Play' : 'Pause');
  b.setAttribute('aria-pressed', isPaused ? 'false' : 'true');
  b.classList.toggle('playing', !isPaused);
  // Rewinding is off in blind mode: the lockout is the training discipline.
  for (const id of ['jump-back1', 'jump-back5']) { const el = $(id); if (el) el.disabled = !!blindMode; }
}

function togglePlay(){
  if (isPaused) return doPlay(true);
  doPause(true);
}

// ---------------- Timeline + relative jumps ----------------
let sessionBounds = null; // {key, startNs, endNs}
let _timelineDragging = false;

/**
 * Earliest and latest times every open pane can render: the latest start and earliest end across
 * the 1s book/tape feed and each chart timeframe (a 5m chart refuses a time in its last bucket).
 */
async function _fetchSessionBounds(symbol, day){
  const tfs = Array.from(new Set(['1s', ..._distinctChartTfs()]));
  const metas = await Promise.all(tfs.map(tf =>
    fetch(`/api/metadata?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&tf=${encodeURIComponent(tf)}`)
      .then(r => r.ok ? r.json() : null)
      .catch(() => null)
  ));
  let startNs = null, endNs = null;
  for (const meta of metas){
    if (!meta) continue;  // no data on disk for that timeframe; loadChartSnapshot falls back to 1s
    // seekable_end_ns is clamped to the last bar. end_ns is the unclamped last event of any kind and
    // can sit past it, since book and tape rows outlive the bars.
    const e = Number(meta.seekable_end_ns ?? meta.end_ns);
    if (Number.isFinite(e) && e > 0) endNs = (endNs == null) ? e : Math.min(endNs, e);
    const s = Number(meta.start_ns);
    if (Number.isFinite(s) && s > 0) startNs = (startNs == null) ? s : Math.max(startNs, s);
  }
  return { startNs, endNs };
}

async function refreshTimelineBounds(){
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  const key = `${symbol}|${day}|${_distinctChartTfs().join(',')}`;
  if (sessionBounds?.key === key) { _syncTimeline(playheadNs); return; }
  const b = await _fetchSessionBounds(symbol, day);
  sessionBounds = (b.startNs != null && b.endNs != null && b.endNs > b.startNs) ? { key, ...b } : null;
  const bar = $('timelineBar'), tl = $('timeline');
  if (!tl) return;
  if (!sessionBounds) {
    tl.disabled = true; bar?.classList.add('empty');
    $('timelineStart').textContent = $('timelineEnd').textContent = '--:--:--';
    return;
  }
  tl.disabled = false; bar?.classList.remove('empty');
  tl.min = '0';
  tl.max = String(Math.floor((sessionBounds.endNs - sessionBounds.startNs) / 1e9));
  $('timelineStart').textContent = nsToEtHms(sessionBounds.startNs);
  $('timelineEnd').textContent = nsToEtHms(sessionBounds.endNs);
  _syncTimeline(playheadNs);
}

function _syncTimeline(ns){
  const tl = $('timeline');
  if (!tl || !sessionBounds || _timelineDragging || ns == null) return;
  tl.value = String(Math.round((Number(ns) - sessionBounds.startNs) / 1e9));
  const pct = Math.max(0, Math.min(100, 100 * (Number(ns) - sessionBounds.startNs) / (sessionBounds.endNs - sessionBounds.startNs)));
  const lbl = $('timelineLbl');
  if (lbl) lbl.textContent = `${pct.toFixed(0)}%`;
}

/** Clamps a jump target to the session and to blind-mode's forward-only rule. Null = refuse. */
function _jumpTarget(curNs, targetNs, bounds, forwardOnly){
  let t = Number(targetNs);
  if (!Number.isFinite(t)) return null;
  if (bounds) t = Math.min(bounds.endNs, Math.max(bounds.startNs, t));
  if (forwardOnly && curNs != null && t < Number(curNs)) return null;
  return Math.round(t);
}

/**
 * Moves the replay to an absolute time, resuming playback if it was running. Going back prunes
 * fills after the target (same as Load), so that asks first when it would discard any.
 */
async function jumpToNs(targetNs){
  const cur = playheadNs ?? loadedStartNs;
  if (cur == null) { setErr('Load a session before jumping.'); return; }
  const t = _jumpTarget(cur, targetNs, sessionBounds, !!blindMode);
  if (t == null) { setErr('Blind mode: the replay clock only moves forward.'); _syncTimeline(cur); return; }
  const lost = fills.filter(f=> Number(f.ts_ns) > t).length;
  if (lost && !confirm(`Rewinding to ${nsToEtHms(t)} removes ${lost} fill(s) made after that time. Continue?`)) {
    _syncTimeline(cur);
    return;
  }
  const wasPlaying = !isPaused;
  stopStream();
  isPaused = true;
  $('ts').value = nsToEt(t);
  await doLoad(true);
  if (wasPlaying) await doPlay(true);
}

function jumpBySeconds(sec){
  const cur = playheadNs ?? loadedStartNs;
  if (cur == null) { setErr('Load a session before jumping.'); return; }
  return jumpToNs(Number(cur) + Number(sec) * 1e9);
}

/** Next/previous option value in a speed list, clamped at the ends. */
function _stepSpeed(values, cur, dir){
  const v = values.map(Number);
  let i = v.indexOf(Number(cur));
  if (i < 0) i = v.findIndex(x=> x >= Number(cur));
  if (i < 0) i = v.length - 1;
  return v[Math.max(0, Math.min(v.length - 1, i + (dir > 0 ? 1 : -1)))];
}

function stepSpeed(dir){
  const sel = $('speed');
  if (!sel) return;
  const next = _stepSpeed(Array.from(sel.options).map(o=>o.value), sel.value, dir);
  if (String(next) === sel.value) return;
  sel.value = String(next);
  sel.dispatchEvent(new Event('change'));
  setStatus(`Speed ${next}x`);
}

async function doPlay(shouldBroadcast=true){
  // Prevent duplicate/overlapping streams (which breaks pause and causes timestamp flicker).
  // If the user hits Play while already playing, stop the old stream and continue from the current
  // playhead. Note the `isPaused = true`: without it this fell through to loadSnapshot(), which
  // rewound to the time in the Time box and called resetTradingToTime -- silently destroying every
  // order and fill of the session on a stray second click.
  if (!isPaused) { stopStream(); isPaused = true; }
  // If paused and we have a playhead, resume from there without reloading.
  if (isPaused && playheadNs != null) {
    isPaused = false;
    startUnifiedStream(playheadNs);
    _syncPlayBtn();
    if (shouldBroadcast) {
      _broadcast({cmd:'play', symbol:$('symbol').value.trim(), day:$('day').value.trim(), ts:$('ts').value.trim(), speed:$('speed').value, playheadNs});
    }
    return;
  }
  const snap = await loadSnapshot();
  if (!snap) return;
  isPaused = false;
  const start = playheadNs ?? loadedStartNs;
  startUnifiedStream(start);
  _syncPlayBtn();
  if (shouldBroadcast) {
    _broadcast({cmd:'play', symbol:$('symbol').value.trim(), day:$('day').value.trim(), ts:$('ts').value.trim(), speed:$('speed').value, playheadNs:start});
  }
}

function doPause(shouldBroadcast=true){
  setStatus('Paused');
  stopStream();
  isPaused = true;
  _syncPlayBtn();
  if (shouldBroadcast) {
    _broadcast({cmd:'pause', symbol:$('symbol').value.trim(), day:$('day').value.trim(), speed:$('speed').value, playheadNs});
  }
}

/**
 * Jumps straight to the end of the session, so a finished day can be reviewed whole -- the bars and
 * every marker on them -- without replaying to the end at 1x.
 *
 * Goes through doLoad() rather than nudging the playhead: the playhead only ever moves forward, so
 * the charts, book and tape only agree on the new time if the session is reloaded there.
 */
async function doSkipToEnd(shouldBroadcast=true){
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  if (!symbol || !day){ setErr('Set a symbol and day before skipping to the end.'); return; }
  stopStream();
  isPaused = true;
  _syncPlayBtn();
  setStatus('Finding end of data…');

  const { endNs } = await _fetchSessionBounds(symbol, day);
  if (endNs == null){
    setStatus('');
    setErr('Skip to end failed: could not find the end of this session.');
    return;
  }
  $('ts').value = nsToEt(endNs);
  await doLoad(shouldBroadcast);
}

$('load').addEventListener('click', ()=>doLoad(true));

$('play').addEventListener('click', ()=>togglePlay());
document.querySelectorAll('[data-jump]').forEach(b=>{
  b.addEventListener('click', ()=>jumpBySeconds(Number(b.getAttribute('data-jump'))));
});
$('err').addEventListener('click', ()=>setErr(''));

// Timeline: the label follows the thumb while dragging; the jump happens on release.
(function initTimeline(){
  const tl = $('timeline');
  if (!tl) return;
  tl.addEventListener('input', ()=>{
    _timelineDragging = true;
    if (sessionBounds) $('timelineLbl').textContent = nsToEtHms(sessionBounds.startNs + Number(tl.value) * 1e9);
  });
  tl.addEventListener('change', async ()=>{
    _timelineDragging = false;
    if (sessionBounds) await jumpToNs(sessionBounds.startNs + Number(tl.value) * 1e9);
  });
})();

// Enter in the symbol / date / time boxes loads, like pressing Load.
for (const id of ['symbol', 'day', 'tsTime']){
  $(id)?.addEventListener('keydown', (e)=>{
    if (e.key === 'Enter' && !e.target.readOnly) { e.preventDefault(); doLoad(true); }
  });
}

$('skip-end').addEventListener('click', ()=>doSkipToEnd(true));

$('next-setup').addEventListener('click', ()=>doNextSetup());

$('blind-day').addEventListener('click', ()=>{
  if (blindMode && drill && !drill.finished && blindAlias === drill.view.alias) {
    if (confirm('Exiting blind ends the drill. Grade it now?')) finishDrill();
    return;
  }
  if (blindMode) exitBlindDay(true);
  else startBlindDay();
});

$('drills-open').addEventListener('click', ()=>{ try { spawnWindowInPage('drills'); } catch {} });

// Changing speed mid-session had no effect: speed was only read when a stream started, so the
// replay kept running at the old rate while the selector showed the new one.
$('speed').addEventListener('change', ()=>{
  if (!isPaused) restartUnifiedStream();
  _broadcast({cmd:'speed', speed:$('speed').value, playheadNs});
});

// Build initial windows
const ws = $('workspace');
function _sizeWorkspace(){
  const top = document.querySelector('.topbar')?.getBoundingClientRect().height ?? 0;
  const tl = $('timelineBar')?.getBoundingClientRect().height ?? 0;
  ws.style.height = `calc(100vh - ${Math.ceil(top + tl)}px)`;
}
_sizeWorkspace();
let _resizeTimer = null;
window.addEventListener('resize', ()=>{
  clearTimeout(_resizeTimer);
  _resizeTimer = setTimeout(()=>{
    _sizeWorkspace();
    // A maximized window tracks the workspace; everything else is only pulled back if it got lost.
    document.querySelectorAll('.win.wmax').forEach(w=>{ const {W,H}=_wsSize(); _setWinRect(w, {x:0,y:0,w:W,h:H}); });
    ensureWindowsOnScreen();
  }, 150);
});

// Restore some state from URL (popouts)
if (QS.get('symbol')) $('symbol').value = QS.get('symbol');
if (QS.get('day')) $('day').value = QS.get('day');
if (QS.get('ts')) $('ts').value = QS.get('ts');
if (QS.get('speed')) $('speed').value = QS.get('speed');

// Populate session catalog (non-blocking; user can still type manual symbol/day/time).
initCatalogDropdown();

// Create windows
makeWindow({
  id: 'l2',
  title: 'LVL2 (Top 10)',
  x: 12, y: 12, w: 420, h: 380,
  bodyHtml: `
    <div class="l2Wrap">
      <div class="l2TopRow">
        <button class="l2Gear" id="l2Gear" title="LVL2 color settings">⚙</button>
      </div>
      <div class="l2Panel" id="l2Panel">
        <div class="l2PanelTitle">LVL2 Tier Colors</div>
        <div class="l2ColorsList" id="l2ColorsList"></div>
        <div class="l2PanelBtns">
          <button class="wbtn" id="l2ColorAdd">Add</button>
          <button class="wbtn" id="l2ColorReset">Reset</button>
          <button class="wbtn" id="l2ColorClose">Close</button>
        </div>
        <div class="l2Small">Applied by level (row 1..10), looping through the list.</div>
      </div>

      <table class="l2">
        <thead>
          <tr>
            <th class="px bidx">Bid Px</th>
            <th class="sz bidx">Bid Sz</th>
            <th class="px askx">Ask Px</th>
            <th class="sz askx">Ask Sz</th>
          </tr>
        </thead>
        <tbody id="l2body"></tbody>
      </table>
      <div class="meta" id="l2meta"></div>
    </div>
  `
});
initL2Window();

makeWindow({
  id: 'tape',
  title: 'Time and Sales',
  x: 444, y: 12, w: 420, h: 520,
  bodyHtml: `
    <div class="tapeBar">
      <label for="tapeMin">Min size</label>
      <input id="tapeMin" type="number" min="0" step="100" placeholder="0"/>
      <span id="tapeMinHint">all prints</span>
    </div>
    <div id="tapeList" role="log" aria-label="Time and sales"></div>
  `
});
(function initTapeFilter(){
  const inp = $('tapeMin'), hint = $('tapeMinHint');
  if (!inp) return;
  const sync = ()=>{ if (hint) hint.textContent = tapeMinSize > 0 ? `hiding prints under ${tapeMinSize}` : 'all prints'; };
  inp.value = tapeMinSize ? String(tapeMinSize) : '';
  sync();
  inp.addEventListener('change', ()=>{
    tapeMinSize = Math.max(0, Math.floor(Number(inp.value) || 0));
    try { localStorage.setItem(TAPE_MIN_KEY, String(tapeMinSize)); } catch {}
    // Prints already listed are hidden/unhidden in place; ones skipped while filtering are gone.
    document.querySelectorAll('#tapeList .tline').forEach(l=>{
      l.hidden = tapeMinSize > 0 && Number(l.dataset.size) < tapeMinSize;
    });
    sync();
  });
})();

makeWindow({
  id: 'entry',
  title: 'Order Entry',
  x: 876, y: 12, w: 520, h: 420,
  bodyHtml: makeEntryHtml()
});
initEntryWindow();

makeWindow({
  id: 'commands',
  title: 'Commands',
  x: 876, y: 444, w: 520, h: 360,
  bodyHtml: makeCommandsHtml()
});
initCommandsWindow();

makeWindow({
  id: 'positions',
  title: 'Positions',
  x: 12, y: 404, w: 640, h: 220,
  bodyHtml: makePositionsHtml()
});
initPositionsWindow();

makeWindow({
  id: 'history',
  title: 'Trading History',
  x: 660, y: 404, w: 736, h: 220,
  bodyHtml: makeHistoryHtml()
});
// history wiring
document.getElementById('hist-clear')?.addEventListener('click', (e)=>{
  e.preventDefault();
  fills = [];
  // NOTE: leaving orders/positions untouched; user may want to keep state but clear prints.
  renderHistory();
});
renderHistory();

makeWindow({
  id: 'bot',
  title: 'Bot Run',
  x: 660, y: 520, w: 760, h: 460,
  bodyHtml: makeBotHtml()
});
initBotWindow();

makeWindow({
  id: 'practice',
  title: 'Practice Session',
  x: 1408, y: 544, w: 420, h: 480,
  bodyHtml: makePracticeHtml()
});
initPracticeWindow();

makeWindow({
  id: 'drills',
  title: 'Skill Drills',
  x: 960, y: 72, w: 480, h: 680,
  bodyHtml: makeDrillsHtml()
});
// New window: stay closed until opened, unless a saved layout already places it.
try {
  const lay = JSON.parse(localStorage.getItem(LAYOUT_STORAGE_KEY) || 'null');
  if (!lay?.windows?.drills) $('drills').style.display = 'none';
} catch {}
initDrillsWindow();

makeWindow({
  id: 'orders',
  title: 'Open Orders',
  x: 12, y: 634, w: 640, h: 240,
  bodyHtml: makeOpenOrdersHtml()
});
document.getElementById('ord-clear')?.addEventListener('click', (e)=>{
  e.preventDefault();
  const nowNs = (playheadNs ?? loadedStartNs ?? null);
  for (const o of orders.values()){
    if (o && (o.status === 'open' || o.status === 'partial')) {
      cancelOrder(o.id, nowNs);
    }
  }
  renderOpenOrders();
});
renderOpenOrders();

makeWindow({
  id: 'settings',
  title: 'Settings',
  x: 660, y: 634, w: 736, h: 420,
  bodyHtml: makeSettingsHtml()
});
initSettingsWindow();

makeWindow({
  id: 'news',
  title: 'Breaking News',
  x: 1408, y: 12, w: 420, h: 520,
  bodyHtml: `
    <div class="newsWrap">
      <div class="newsTop">
        <div class="newsTitle">Catalysts (replayed at wire time)</div>
        <div class="newsCount" id="newsCount"></div>
      </div>
      <div class="newsList" id="newsList">
        <div class="newsEmpty">Load a symbol to see breaking news as the replay reaches each headline.</div>
      </div>
    </div>
  `
});
initNewsWindow();

// Top-bar window buttons, grouped after the playback controls.
function _topbarButton(text, title){
  const b = document.createElement('button');
  b.textContent = text;
  b.className = 'primary';
  if (title) b.title = title;
  document.querySelector('.topbar').insertBefore(b, document.querySelector('.spacer'));
  return b;
}
const addBtn = _topbarButton('Add Chart', 'Add a 1s chart (change its timeframe in the chart)');
addBtn.addEventListener('click', ()=>{
  const ch = createChartWindow('1s');
  tvResize(ch);
  if (loadedStartNs != null) loadChartSnapshot(ch);
});

// Window picker (spawn copies via popout; charts can be spawned in-workspace)
function spawnWindowInPage(id){
  const w = document.getElementById(id);
  if (!w) return;
  const wasVisible = _winVisible(w);
  _showWin(w);
  // Nudge an already-open window so a repeat click is visibly "something", then keep it reachable.
  if (wasVisible) {
    const r = _winRect(w);
    _setWinRect(w, { ...r, x: r.x + 12, y: r.y + 12 });
  }
  ensureWindowsOnScreen();
  try { bringToFront(w); } catch {}
  try { scheduleLayoutSave(); } catch {}
}

const winBtn = _topbarButton('Windows', 'Open windows, charts and layout presets');
winBtn.setAttribute('aria-haspopup', 'true');
winBtn.setAttribute('aria-expanded', 'false');

// Quick access: Settings button (shows the Settings window)
const settingsBtn = _topbarButton('Settings', 'Hotkeys, trading rules, layout and about');
settingsBtn.addEventListener('click', (e)=>{
  e.preventDefault();
  try { spawnWindowInPage('settings'); } catch {}
});

const winPanel = document.createElement('div');
winPanel.className = 'popPanel';
winPanel.setAttribute('role', 'dialog');
winPanel.setAttribute('aria-label', 'Window picker');
winPanel.innerHTML = `
  <div class="popHead">
    <div class="popTitle">Windows</div>
    <button class="wbtn" id="wp-close">Close</button>
  </div>
  <div class="popTitle">Layout</div>
  <div class="popBtns">
    <button class="wbtn primary" data-layout="trading" title="Book, tape, charts, order entry, positions and orders">Trading</button>
    <button class="wbtn primary" data-layout="review" title="Charts, bot run and trade history">Review</button>
    <button class="wbtn" data-layout="tile" title="Arrange every open window in a grid">Tile</button>
    <button class="wbtn" data-layout="reset" title="Built-in positions and the default 5m / 1m / 10s charts">Reset</button>
  </div>
  <div class="popTitle">Show window</div>
  <div class="popBtns">
    <button class="wbtn" data-win="l2">LVL2</button>
    <button class="wbtn" data-win="tape">Tape</button>
    <button class="wbtn" data-win="entry">Order Entry</button>
    <button class="wbtn" data-win="commands">Commands</button>
    <button class="wbtn" data-win="positions">Positions</button>
    <button class="wbtn" data-win="history">History</button>
    <button class="wbtn" data-win="bot">Bot</button>
    <button class="wbtn" data-win="practice">Practice</button>
    <button class="wbtn" data-win="drills">Drills</button>
    <button class="wbtn" data-win="orders">Open Orders</button>
    <button class="wbtn" data-win="news">News</button>
    <button class="wbtn" data-win="settings">Settings</button>
  </div>
  <div class="popTitle">Add chart</div>
  <div class="popBtns">
    <button class="wbtn" data-chart="1s">1s</button>
    <button class="wbtn" data-chart="10s">10s</button>
    <button class="wbtn" data-chart="1m">1m</button>
    <button class="wbtn" data-chart="5m">5m</button>
  </div>
  <div class="entryHint">Charts can be added repeatedly. Double-click any title bar to maximize it.</div>
`;
document.body.appendChild(winPanel);

function _setWinPanel(open){
  winPanel.classList.toggle('open', !!open);
  winBtn.setAttribute('aria-expanded', open ? 'true' : 'false');
  if (open) {
    const r = winBtn.getBoundingClientRect();
    winPanel.style.top = `${Math.round(r.bottom + 6)}px`;
  }
}
winBtn.addEventListener('click', ()=> _setWinPanel(!winPanel.classList.contains('open')));
winPanel.querySelector('#wp-close')?.addEventListener('click', (e)=>{ e.preventDefault(); _setWinPanel(false); });
document.addEventListener('keydown', (e)=>{ if (e.key === 'Escape' && winPanel.classList.contains('open')) _setWinPanel(false); });
document.addEventListener('mousedown', (e)=>{
  if (winPanel.classList.contains('open') && !winPanel.contains(e.target) && e.target !== winBtn) _setWinPanel(false);
});
winPanel.querySelectorAll('button[data-layout]').forEach(b=>{
  b.addEventListener('click', (e)=>{ e.preventDefault(); runLayoutAction(b.getAttribute('data-layout')); _setWinPanel(false); });
});
winPanel.querySelectorAll('button[data-win]').forEach(b=>{
  b.addEventListener('click', (e)=>{
    e.preventDefault();
    const id = b.getAttribute('data-win');
    if (id) spawnWindowInPage(id);
  });
});
winPanel.querySelectorAll('button[data-chart]').forEach(b=>{
  b.addEventListener('click', async (e)=>{
    e.preventDefault();
    const tf = b.getAttribute('data-chart') || '1s';
    const ch = createChartWindow(tf);
    tvResize(ch);
    if (loadedStartNs != null) await loadChartSnapshot(ch);
    try { scheduleLayoutSave(); } catch {}
  });
});

// Icon-only buttons get names for screen readers.
for (const [id, label] of [['l2Gear', 'LVL2 color settings'], ['pos-gear', 'Position columns']]){
  $(id)?.setAttribute('aria-label', label);
}

function _placeWin(win, x, y, w, h){
  win.style.left = `${x}px`;
  win.style.top = `${y}px`;
  win.style.width = `${w}px`;
  win.style.height = `${h}px`;
}

// Apply saved layout (from disk/localStorage)
const _layout = loadLayout();
applyLayoutToExistingWindows(_layout);

// Charts: restore from layout if present, otherwise create defaults
const _chartLayouts = Array.isArray(_layout?.charts) ? _layout.charts : [];
for (const c of (_chartLayouts.length ? _chartLayouts : DEFAULT_CHART_LAYOUT)){
  const ch = createChartWindow(c?.tf || '1s');
  _placeWin(ch.win, Number(c.x ?? 12), Number(c.y ?? 548), Number(c.w ?? 460), Number(c.h ?? 520));
  if (c.min) toggleMinimizeWindow(ch.win);
  tvResize(ch);
}

// A layout saved on a bigger monitor can put windows past the edge of this one.
if (!POPOUT) {
  const moved = ensureWindowsOnScreen();
  if (moved) setStatus(`Moved ${moved} window${moved === 1 ? '' : 's'} that ran off-screen into view`);
}

// Save layout shortly after initial render (creates/updates Configs/layout.json)
setTimeout(()=>{ try { scheduleLayoutSave(); } catch {} }, 800);

// Popout mode: show only the requested window and maximize it
if (POPOUT){
  document.querySelectorAll('.win').forEach(w=>{
    if (w.id !== POPOUT) w.style.display = 'none';
  });
  const w = document.getElementById(POPOUT);
  if (w){
    w.style.display = 'block';
    w.style.left = '10px';
    w.style.top = '10px';
    w.style.width = 'calc(100% - 20px)';
    w.style.height = 'calc(100% - 20px)';
  }
}

// init snapshot
loadSnapshot().then(()=>{ _syncPlayBtn(); refreshTimelineBounds(); }).catch(()=>{});
// init news (optional dataset; reveals as the playhead advances)
loadNews();
</script>
</body>
</html>
"""


def _sanitize_cfg_filename(filename: str) -> str:
    """
    Allow user-provided filenames for Configs/, but prevent path traversal and weird device names.
    Returns a safe filename ending in .json.
    """
    name = str(filename or "").strip()
    if not name:
        raise ValueError("filename is required")
    # prevent traversal / separators
    if Path(name).name != name:
        raise ValueError("invalid filename")
    # normalize extension
    if not name.lower().endswith(".json"):
        name = f"{name}.json"
    # keep it simple and cross-platform safe
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 _.\-]{0,120}\.json", name):
        raise ValueError("filename must be simple (letters/numbers/space/_/./-) and <= 125 chars, ending with .json")
    return name


def _price_to_float(x: Any) -> Optional[float]:
    if x is None:
        return None
    try:
        # Databento can emit float prices (double) or legacy fixed-int prices.
        # np.integer must be matched explicitly: it is NOT a subclass of int, so a numpy-backed
        # fixed-int ladder would skip the 1e9 rescale and report prices a billion times too high.
        if isinstance(x, (int, np.integer)) and not isinstance(x, bool):
            return float(x) / FIXED_PRICE_SCALE
        v = float(x)
        # A NaN padding slot in a numpy ladder means "no level", not a price.
        return None if v != v else v
    except (TypeError, ValueError, OverflowError):
        # Deliberately narrow: a blanket `except Exception` here hid a NameError for years, turning
        # a broken import into "every price is None" rather than a crash.
        return None


def _size_to_int(x: Any) -> int:
    """Size counterpart to _price_to_float: a NaN padding slot means "no level", so 0 shares.

    A recorded session writes null for depth levels the venue never published -- IB routinely
    shows fewer than 10 on a thin small cap -- and pyarrow reads a nullable int column back as
    float64 with NaN in the holes. The price side above has always tolerated that; this side
    did `int(nan)` instead and took the whole snapshot down with a 500, which made a recorded
    day impossible to open even once its bars existed.
    """
    if x is None:
        return 0
    try:
        v = float(x)
    except (TypeError, ValueError, OverflowError):
        return 0
    # NaN is the padding slot, not a size.
    return 0 if v != v else int(v)


def _ts_to_ns(x: Any) -> int:
    """
    Normalize parquet ts_event values to UTC epoch ns int.
    Handles:
    - int/uint64 ns
    - datetime with tzinfo (pyarrow timestamp[ns, tz=UTC] becomes datetime in to_pydict())
    """
    if x is None:
        return 0
    if isinstance(x, int):
        return int(x)
    if hasattr(x, "timestamp"):
        # NOT int(x.timestamp() * 1e9): timestamp() is a float64 and current epoch nanoseconds
        # (~1.8e18) exceed the 2^53 exact-integer range, so that loses up to ~256ns per value and is
        # not even monotonic in its error. Compose from integer parts instead.
        if getattr(x, "tzinfo", None) is None:
            # Parquet timestamps are UTC; a naive value must not be read as server-local time.
            x = x.replace(tzinfo=timezone.utc)
        return int(x.timestamp() // 1) * 1_000_000_000 + int(getattr(x, "microsecond", 0)) * 1_000
    return int(x)


def _parse_ts_et_to_ns(ts_text: str, tz_name: str) -> int:
    """
    Parse user input datetime (assumed in America/New_York by default) into UTC epoch ns.
    Accepted formats:
      - YYYY-MM-DD HH:MM:SS
      - YYYY-MM-DD HH:MM:SS.sss
      - ISO 8601 variants (space or 'T')
    """
    s = ts_text.strip().replace("T", " ")
    # allow trailing Z
    if s.endswith("Z"):
        # treat as UTC
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        dt_utc = dt.astimezone(timezone.utc)
        return int(dt_utc.timestamp() * 1e9)

    # Python's fromisoformat supports "YYYY-MM-DD HH:MM:SS[.ffffff]" and offset forms
    try:
        dt = datetime.fromisoformat(s)
    except Exception as e:
        raise ValueError(f"Invalid datetime format: {ts_text}") from e

    if dt.tzinfo is None:
        if ZoneInfo is None:
            raise ValueError("Timezone support unavailable (zoneinfo missing). Provide an explicit UTC offset, e.g. 2026-01-05T14:30:00+00:00")
        dt = dt.replace(tzinfo=ZoneInfo(tz_name))
    dt_utc = dt.astimezone(timezone.utc)
    return int(dt_utc.timestamp() * 1e9)


@dataclass(frozen=True)
class LoadedDay:
    symbol: str
    day: str
    data_dir: Path
    tz_name: str
    tf: str  # "1s" | "10s" | "1m" | "5m"

    # MBP10
    mbp_ts: List[int]
    bid_px: List[List[Any]]
    bid_sz: List[List[int]]
    ask_px: List[List[Any]]
    ask_sz: List[List[int]]

    # trades
    trd_ts: List[int]
    trd_px: List[Any]
    trd_sz: List[int]

    # ohlcv (1s or 10s)
    ohl_ts: List[int]
    ohl_o: List[Any]
    ohl_h: List[Any]
    ohl_l: List[Any]
    ohl_c: List[Any]
    ohl_v: List[int]

    def bounds(self) -> Tuple[int, int]:
        lo = min(
            self.mbp_ts[0] if self.mbp_ts else 2**63 - 1,
            self.trd_ts[0] if self.trd_ts else 2**63 - 1,
            self.ohl_ts[0] if self.ohl_ts else 2**63 - 1,
        )
        hi = max(
            self.mbp_ts[-1] if self.mbp_ts else 0,
            self.trd_ts[-1] if self.trd_ts else 0,
            self.ohl_ts[-1] if self.ohl_ts else 0,
        )
        return lo, hi


# Full LoadedDay objects, keyed by (symbol, day, data_dir, tf). NOTE: the heavy list payloads
# inside each LoadedDay are SHARED references from the caches below, so holding one LoadedDay
# per timeframe does NOT duplicate the (large) MBP-10 book and trades in memory.
_CACHE: "OrderedDict[Tuple[str, str, str, str], LoadedDay]" = OrderedDict()

# Book + tape, loaded once per (symbol, day, data_dir) and reused across all timeframes.
_BOOKTAPE_CACHE: "OrderedDict[Tuple[str, str, str], Dict[str, Any]]" = OrderedDict()

# OHLCV series, loaded/gap-filled once per (symbol, day, data_dir, tf).
_OHLCV_CACHE: "OrderedDict[Tuple[str, str, str, str], Dict[str, Any]]" = OrderedDict()

# Breaking-news items, loaded once per (symbol, day, data_dir). Optional dataset:
# produced by Data/download_news.py as news.<DAY>.parquet. Missing file => empty list.
_NEWS_CACHE: "OrderedDict[Tuple[str, str, str], List[Dict[str, Any]]]" = OrderedDict()

_TF_NS = {
    "1s": int(1e9),
    "10s": int(10e9),
    "1m": int(60e9),
    "5m": int(300e9),
}

# --- Cache bounds and load serialization -------------------------------------------------------
#
# The caches above were unbounded dicts, and nothing was ever evicted: every symbol-day the user
# browsed stayed resident for the life of the process, so a session of comparing candidates walked
# the server into the OOM killer. They are now bounded LRUs.
#
# Separately, a cold (symbol, day) took multiple seconds to read. Nothing serialized that work, so
# the snapshot request, the /api/warm call and each chart's request all missed the cache and all
# started the SAME multi-gigabyte parquet read concurrently. _load_once serializes per key: the
# first caller loads, the rest wait and get the cached result.
_BOOKTAPE_CACHE_MAX = 3   # each entry is the heaviest object in the process
_OHLCV_CACHE_MAX = 24     # ~4 timeframes x 6 symbol-days
_DAY_CACHE_MAX = 32
_NEWS_CACHE_MAX = 64

_CACHE_LOCK = threading.Lock()
_LOAD_LOCKS: Dict[Tuple[Any, ...], threading.Lock] = {}
_LOAD_LOCKS_GUARD = threading.Lock()


def _cache_get(cache: "OrderedDict[Any, Any]", key: Any) -> Any:
    with _CACHE_LOCK:
        if key not in cache:
            return None
        cache.move_to_end(key)
        return cache[key]


def _cache_put(cache: "OrderedDict[Any, Any]", key: Any, value: Any, max_items: int) -> Any:
    with _CACHE_LOCK:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > max_items:
            cache.popitem(last=False)
        return value


def _load_once(cache: "OrderedDict[Any, Any]", key: Any, max_items: int, loader):
    """Return cache[key], computing it at most once even under concurrent callers."""
    hit = _cache_get(cache, key)
    if hit is not None:
        return hit
    with _LOAD_LOCKS_GUARD:
        lock = _LOAD_LOCKS.setdefault(key, threading.Lock())
    with lock:
        # Re-check: another caller may have populated it while we waited.
        hit = _cache_get(cache, key)
        if hit is not None:
            return hit
        value = loader()
        _cache_put(cache, key, value, max_items)
    with _LOAD_LOCKS_GUARD:
        _LOAD_LOCKS.pop(key, None)
    return value


def _gapfill_ohlcv(
    ts: List[int],
    o: List[Any],
    h: List[Any],
    l: List[Any],
    c: List[Any],
    v: List[int],
    tf_ns: int,
) -> Tuple[List[int], List[Any], List[Any], List[Any], List[Any], List[int]]:
    """
    Forward-fill interior gaps in a sparse OHLCV series.

    Databento ohlcv-1s (and bars derived from it) only contain buckets that had activity, so a
    quiet stretch shows up as a hole in time. We synthesize flat bars for the missing buckets
    (open=high=low=close=previous close, volume=0) so the chart keeps advancing one bucket at a
    time instead of stalling until the next real print. Only gaps strictly between the first and
    last real bar are filled (we never invent data before the first or after the last print).
    """
    n = len(ts)
    if n <= 1 or tf_ns <= 0:
        return ts, o, h, l, c, v
    out_ts: List[int] = []
    out_o: List[Any] = []
    out_h: List[Any] = []
    out_l: List[Any] = []
    out_c: List[Any] = []
    out_v: List[int] = []
    for i in range(n):
        if i > 0:
            prev_t = int(ts[i - 1])
            cur_t = int(ts[i])
            gap = cur_t - prev_t
            if gap > tf_ns:
                # Number of missing buckets between prev and current.
                missing = (gap // tf_ns) - 1
                # Safety cap: avoid pathological fills if timestamps are malformed.
                if missing > 0:
                    flat = out_c[-1]
                    t = prev_t + tf_ns
                    for _ in range(int(missing)):
                        out_ts.append(int(t))
                        out_o.append(flat)
                        out_h.append(flat)
                        out_l.append(flat)
                        out_c.append(flat)
                        out_v.append(0)
                        t += tf_ns
        out_ts.append(int(ts[i]))
        out_o.append(o[i])
        out_h.append(h[i])
        out_l.append(l[i])
        out_c.append(c[i])
        out_v.append(int(v[i]))
    return out_ts, out_o, out_h, out_l, out_c, out_v


def _bars_from_tape(
    trd_ts: List[int],
    trd_px: List[Any],
    trd_sz: List[int],
    tf_ns: int,
) -> Optional[Tuple[List[int], List[float], List[float], List[float], List[float], List[int]]]:
    """
    Aggregate the trade tape into OHLCV bars bucketed at floor(ts / tf_ns) * tf_ns.

    During playback the client builds the in-progress bar from these same prints, so historical
    bars must come from the tape too. The original vendor OHLCV files only count a subset of
    venues (typically 3-5% of the consolidated tape), so a seek swapped tape-sized bars for
    near-empty ones. Returns None when the tape has no usable prints. Expects ascending trd_ts.
    """
    if not trd_ts or tf_ns <= 0:
        return None
    ts = np.asarray(trd_ts, dtype=np.int64)
    px = np.asarray(trd_px, dtype=np.float64)
    sz = np.asarray(trd_sz, dtype=np.int64)
    ok = np.isfinite(px) & (px > 0) & (sz > 0)
    if not ok.any():
        return None
    ts, px, sz = ts[ok], px[ok], sz[ok]
    bucket = (ts // tf_ns) * tf_ns
    starts = np.concatenate(([0], np.flatnonzero(np.diff(bucket)) + 1))
    ends = np.concatenate((starts[1:], [len(ts)]))
    return (
        bucket[starts].tolist(),
        px[starts].tolist(),
        np.maximum.reduceat(px, starts).tolist(),
        np.minimum.reduceat(px, starts).tolist(),
        px[ends - 1].tolist(),
        np.add.reduceat(sz, starts).tolist(),
    )


def _read_parquet_cols(
    path: Path,
    columns: List[str],
    filters: Optional[List[Tuple[str, str, Any]]] = None,
) -> Dict[str, List[Any]]:
    try:
        # Use predicate pushdown when available (symbol filter), to avoid scanning full datasets.
        tab = pq.read_table(path, columns=columns, filters=filters)
    except TypeError:
        # Older pyarrow cannot push the predicate down. Apply it here instead of silently dropping
        # it: a day file holds every symbol interleaved, so an unfiltered read would return a
        # plausible-looking but completely wrong mixture of tickers.
        tab = pq.read_table(path, columns=columns)
        for col_name, op, value in filters or []:
            if op != "=":
                raise ValueError(f"unsupported filter operator without pushdown: {op!r}")
            tab = tab.filter(pc.equal(tab[col_name], pa.scalar(value)))
    # Avoid pyarrow converting timestamp[ns] columns into python datetime (microsecond-only)
    # which can throw without pandas installed. We keep timestamps as raw int64 ns.
    out: Dict[str, List[Any]] = {}
    for name in columns:
        col = tab[name]  # ChunkedArray
        try:
            if pa.types.is_timestamp(col.type):
                # Normalize the UNIT first. Casting timestamp[us] straight to int64 yields
                # microseconds, which downstream code reads as nanoseconds -- a silent 1000x error
                # that would place the whole session in January 1970.
                col = col.cast(pa.timestamp("ns")).cast(pa.int64())
        except Exception:
            # Best-effort: if inspection/cast fails, fall back to raw values.
            pass
        out[name] = col.to_pylist()
    return out


def _read_parquet_matrix(
    path: Path,
    columns: List[str],
    filters: Optional[List[Tuple[str, str, Any]]] = None,
) -> "np.ndarray":
    """
    Read several numeric columns as a single 2-D numpy array (rows x len(columns)).

    Used for the MBP-10 price/size ladders. Converting those 40 values per row into Python lists of
    boxed scalars cost ~1.7 GB for one 424k-row symbol-day (and 5-6 GB for a busy one); as a numpy
    matrix the same data is ~160 bytes/row. Indexing stays `arr[i][j]`, so callers are unchanged.
    """
    try:
        tab = pq.read_table(path, columns=columns, filters=filters)
    except TypeError:
        tab = pq.read_table(path, columns=columns)
        for col_name, op, value in filters or []:
            if op != "=":
                raise ValueError(f"unsupported filter operator without pushdown: {op!r}")
            tab = tab.filter(pc.equal(tab[col_name], pa.scalar(value)))
    if tab.num_rows == 0:
        return np.empty((0, len(columns)), dtype=np.float64)
    cols = [tab[name].to_numpy(zero_copy_only=False) for name in columns]
    return np.stack(cols, axis=1)


def _load_booktape(symbol: str, day: str, data_dir: Path) -> Dict[str, Any]:
    """Load (and cache) the MBP-10 book + trades for a (symbol, day). Shared across timeframes."""
    key = (symbol, day, str(data_dir))
    return _load_once(
        _BOOKTAPE_CACHE, key, _BOOKTAPE_CACHE_MAX, lambda: _load_booktape_uncached(symbol, day, data_dir)
    )


def _load_booktape_uncached(symbol: str, day: str, data_dir: Path) -> Dict[str, Any]:
    mbp_path = market_files.resolve(data_dir, day, market_files.BOOK)
    trd_path = market_files.resolve(data_dir, day, market_files.TAPE)
    if not mbp_path.is_file():
        raise FileNotFoundError(f"Missing parquet: {mbp_path}")
    if not trd_path.is_file():
        raise FileNotFoundError(f"Missing parquet: {trd_path}")

    bid_px_cols = [f"bid_px_{i:02d}" for i in range(10)]
    bid_sz_cols = [f"bid_sz_{i:02d}" for i in range(10)]
    ask_px_cols = [f"ask_px_{i:02d}" for i in range(10)]
    ask_sz_cols = [f"ask_sz_{i:02d}" for i in range(10)]

    sym_filter = [("symbol", "=", symbol)]
    mbp = _read_parquet_cols(mbp_path, ["ts_event"], filters=sym_filter)
    mbp_ts = [_ts_to_ns(x) for x in mbp["ts_event"]]

    # The 40 ladder columns are read as numpy matrices rather than lists of boxed Python scalars:
    # same values, roughly an order of magnitude less memory, and `arr[i][j]` still works.
    bid_px = _read_parquet_matrix(mbp_path, bid_px_cols, filters=sym_filter)
    bid_sz = _read_parquet_matrix(mbp_path, bid_sz_cols, filters=sym_filter)
    ask_px = _read_parquet_matrix(mbp_path, ask_px_cols, filters=sym_filter)
    ask_sz = _read_parquet_matrix(mbp_path, ask_sz_cols, filters=sym_filter)
    for name, arr in (("bid", bid_px), ("ask", ask_px)):
        if len(arr) != len(mbp_ts):
            raise ValueError(
                f"{name} ladder row count ({len(arr)}) does not match timestamps ({len(mbp_ts)}) in {mbp_path.name}"
            )

    # Same ascending-order requirement as the tape and the bars; see _load_ohlcv. The ladders are
    # numpy matrices, so reorder them with the same permutation to keep each row with its timestamp.
    if any(mbp_ts[i] < mbp_ts[i - 1] for i in range(1, len(mbp_ts))):
        order = np.argsort(np.asarray(mbp_ts, dtype=np.int64), kind="stable")
        mbp_ts = [mbp_ts[i] for i in order]
        bid_px, bid_sz = bid_px[order], bid_sz[order]
        ask_px, ask_sz = ask_px[order], ask_sz[order]
        print(f"[warn] {mbp_path.name} (symbol={symbol}): book snapshots were not sorted by "
              f"timestamp; sorted {len(mbp_ts)} rows at load time.")

    trd_cols = ["ts_event", "symbol", "price", "size"]
    trd = _read_parquet_cols(trd_path, trd_cols, filters=[("symbol", "=", symbol)])
    trd_ts = [_ts_to_ns(x) for x in trd["ts_event"]]
    trd_px = [x for x in trd["price"]]
    trd_sz = [int(x) for x in trd["size"]]

    # The tape is binary-searched to position the replay cursor, so it must be ascending. Files
    # written by incremental downloads are not: see the sort in _load_ohlcv for the full reasoning.
    if any(trd_ts[i] < trd_ts[i - 1] for i in range(1, len(trd_ts))):
        order = sorted(range(len(trd_ts)), key=trd_ts.__getitem__)
        trd_ts = [trd_ts[i] for i in order]
        trd_px = [trd_px[i] for i in order]
        trd_sz = [trd_sz[i] for i in order]
        print(f"[warn] {trd_path.name} (symbol={symbol}): trades were not sorted by timestamp; "
              f"sorted {len(trd_ts)} prints at load time.")

    out = {
        "mbp_ts": mbp_ts,
        "bid_px": bid_px,
        "bid_sz": bid_sz,
        "ask_px": ask_px,
        "ask_sz": ask_sz,
        "trd_ts": trd_ts,
        "trd_px": trd_px,
        "trd_sz": trd_sz,
    }
    return out


def _load_news(symbol: str, day: str, data_dir: Path) -> List[Dict[str, Any]]:
    """
    Load (and cache) breaking-news items for a (symbol, day).

    Reads the optional `news.<DAY>.parquet` produced by Data/download_news.py. The file is not
    required for replay; if it is absent (or has no rows for this symbol) we simply return [].
    Items are returned sorted ascending by ts_ns so the UI can reveal them as the playhead passes.
    """
    key = (symbol, day, str(data_dir))
    return _load_once(
        _NEWS_CACHE, key, _NEWS_CACHE_MAX, lambda: _load_news_uncached(symbol, day, data_dir)
    )


def _load_news_uncached(symbol: str, day: str, data_dir: Path) -> List[Dict[str, Any]]:
    news_path = data_dir / f"news.{day}.parquet"
    if not news_path.exists():
        return []

    cols = ["ts_event", "symbol", "headline", "body", "source", "url", "id"]
    try:
        data = _read_parquet_cols(news_path, cols, filters=[("symbol", "=", symbol)])
    except Exception:
        # Be permissive: a malformed/old news file should never break market-data replay.
        return []

    ts = [_ts_to_ns(x) for x in data.get("ts_event", [])]
    items: List[Dict[str, Any]] = []
    for i in range(len(ts)):
        items.append(
            {
                "ts_ns": int(ts[i]),
                "headline": str((data.get("headline") or [""] * len(ts))[i] or ""),
                "body": str((data.get("body") or [""] * len(ts))[i] or ""),
                "source": str((data.get("source") or [""] * len(ts))[i] or ""),
                "url": str((data.get("url") or [""] * len(ts))[i] or ""),
                "id": str((data.get("id") or [""] * len(ts))[i] or ""),
            }
        )
    items.sort(key=lambda x: x["ts_ns"])
    return items


def _load_ohlcv(symbol: str, day: str, data_dir: Path, tf: str) -> Dict[str, Any]:
    """Load (and cache) the OHLCV series for a (symbol, day, tf), applying gap-fill if enabled."""
    key = (symbol, day, str(data_dir), tf)
    return _load_once(
        _OHLCV_CACHE, key, _OHLCV_CACHE_MAX, lambda: _load_ohlcv_uncached(symbol, day, data_dir, tf)
    )


def _load_ohlcv_uncached(symbol: str, day: str, data_dir: Path, tf: str) -> Dict[str, Any]:
    ohl_path = market_files.resolve(data_dir, day, f"ohlcv-{tf}")
    if not ohl_path.is_file():
        raise FileNotFoundError(f"Missing parquet: {ohl_path} (requested tf={tf})")

    # OHLCV timestamp column name differs by dataset/timeframe:
    # - Some files use `ts_event` (common in Databento schemas)
    # - Others use `ts` (observed in generated/aggregated OHLCV parquet)
    ohl_pf = pq.ParquetFile(ohl_path)
    ohl_schema_names = ohl_pf.schema.names
    ohl_ts_col = "ts_event" if "ts_event" in ohl_schema_names else "ts"
    ohl_cols = [ohl_ts_col, "symbol", "open", "high", "low", "close", "volume"]
    ohl = _read_parquet_cols(ohl_path, ohl_cols, filters=[("symbol", "=", symbol)])
    if not ohl.get(ohl_ts_col):
        try:
            nrows = int(getattr(getattr(ohl_pf, "metadata", None), "num_rows", 0) or 0)
        except Exception:
            nrows = 0
        if nrows <= 0:
            raise ValueError(
                f"OHLCV parquet is empty: {ohl_path} (tf={tf}). "
                f"This typically happens when higher-timeframe bars were built from sparse 1s input and all buckets were dropped. "
                f"Try tf=1s/10s or rebuild bars."
            )
        # Parquet has rows, but none matched this symbol.
        sample_syms: List[str] = []
        try:
            # Sample from the first row group to keep this lightweight.
            rg0 = ohl_pf.read_row_group(0, columns=["symbol"])
            sample_syms = sorted(set(rg0["symbol"].to_pylist()))[:20]
        except Exception:
            sample_syms = []
        raise ValueError(
            f"OHLCV parquet has {nrows} rows but 0 rows matched symbol={symbol!r}: {ohl_path} (tf={tf}). "
            + (f"Sample symbols: {sample_syms}" if sample_syms else "Could not sample symbols.")
        )
    ohl_ts = [_ts_to_ns(x) for x in ohl[ohl_ts_col]]
    ohl_o = [x for x in ohl["open"]]
    ohl_h = [x for x in ohl["high"]]
    ohl_l = [x for x in ohl["low"]]
    ohl_c = [x for x in ohl["close"]]
    ohl_v = [int(x) for x in ohl["volume"]]

    # Never trust on-disk row order.
    #
    # Every lookup below (_resolve_effective_ts, _candles_window, the stream cursor) binary-searches
    # ohl_ts. Incremental downloads concatenate parquet files without re-sorting, so a day file can
    # hold two independently-sorted runs -- and a bisect over that returns nonsense: wrong windows,
    # more bars than were asked for, and a descending timestamp handed to the chart, which makes
    # Lightweight Charts throw "Value is null" out of its paint pass. Sorting here repairs every
    # existing file at load time instead of requiring a re-download.
    if any(ohl_ts[i] < ohl_ts[i - 1] for i in range(1, len(ohl_ts))):
        order = sorted(range(len(ohl_ts)), key=ohl_ts.__getitem__)
        ohl_ts = [ohl_ts[i] for i in order]
        ohl_o = [ohl_o[i] for i in order]
        ohl_h = [ohl_h[i] for i in order]
        ohl_l = [ohl_l[i] for i in order]
        ohl_c = [ohl_c[i] for i in order]
        ohl_v = [ohl_v[i] for i in order]
        print(f"[warn] {ohl_path.name} (tf={tf}, symbol={symbol}): rows were not sorted by "
              f"timestamp; sorted {len(ohl_ts)} bars at load time.")

    if GAPFILL_OHLCV:
        tf_ns = _TF_NS.get(tf, int(1e9))
        ohl_ts, ohl_o, ohl_h, ohl_l, ohl_c, ohl_v = _gapfill_ohlcv(
            ohl_ts, ohl_o, ohl_h, ohl_l, ohl_c, ohl_v, tf_ns
        )

    out = {
        "ohl_ts": ohl_ts,
        "ohl_o": ohl_o,
        "ohl_h": ohl_h,
        "ohl_l": ohl_l,
        "ohl_c": ohl_c,
        "ohl_v": ohl_v,
    }
    return out


def _load_day(symbol: str, day: str, data_dir: Path, tz_name: str, tf: str) -> LoadedDay:
    tf = tf.strip()
    if tf not in ("1s", "10s", "1m", "5m"):
        raise ValueError("tf must be one of: 1s, 10s, 1m, 5m")
    # tz_name is part of the key: it is stored on the LoadedDay and drives timestamp formatting, so
    # keying without it served a cached day built under a different timezone.
    key = (symbol, day, str(data_dir), f"{tf}|{tz_name}")
    return _load_once(
        _CACHE, key, _DAY_CACHE_MAX, lambda: _load_day_uncached(symbol, day, data_dir, tz_name, tf)
    )


def _load_day_uncached(symbol: str, day: str, data_dir: Path, tz_name: str, tf: str) -> LoadedDay:
    bt = _load_booktape(symbol, day, data_dir)
    ohl = _load_ohlcv(symbol, day, data_dir, tf)
    tf_ns = _TF_NS.get(tf, int(1e9))
    tape = _bars_from_tape(bt["trd_ts"], bt["trd_px"], bt["trd_sz"], tf_ns)
    if tape is not None:
        if GAPFILL_OHLCV:
            tape = _gapfill_ohlcv(*tape, tf_ns)
        ohl = dict(zip(("ohl_ts", "ohl_o", "ohl_h", "ohl_l", "ohl_c", "ohl_v"), tape))

    loaded = LoadedDay(
        symbol=symbol,
        day=day,
        data_dir=data_dir,
        tz_name=tz_name,
        tf=tf,
        # Shared references (no copy): MBP + trades are loaded once per (symbol, day).
        mbp_ts=bt["mbp_ts"],
        bid_px=bt["bid_px"],
        bid_sz=bt["bid_sz"],
        ask_px=bt["ask_px"],
        ask_sz=bt["ask_sz"],
        trd_ts=bt["trd_ts"],
        trd_px=bt["trd_px"],
        trd_sz=bt["trd_sz"],
        ohl_ts=ohl["ohl_ts"],
        ohl_o=ohl["ohl_o"],
        ohl_h=ohl["ohl_h"],
        ohl_l=ohl["ohl_l"],
        ohl_c=ohl["ohl_c"],
        ohl_v=ohl["ohl_v"],
    )
    return loaded


def _bisect_right(a: List[int], x: int) -> int:
    lo, hi = 0, len(a)
    while lo < hi:
        mid = (lo + hi) // 2
        if x < a[mid]:
            hi = mid
        else:
            lo = mid + 1
    return lo


def _bisect_left(a: List[int], x: int) -> int:
    lo, hi = 0, len(a)
    while lo < hi:
        mid = (lo + hi) // 2
        if a[mid] < x:
            lo = mid + 1
        else:
            hi = mid
    return lo


def _book_at_or_before(day: LoadedDay, ts_ns: int) -> Tuple[Optional[int], Dict[str, Any]]:
    """
    Book state as of ts_ns, or an EMPTY book if the feed has not started yet.

    Previously an out-of-range request clamped to index 0 and returned the FIRST snapshot -- which
    is timestamped after ts_ns -- presenting future book state as the present. That is reachable on
    the common path, because /api/catalog advertises the earliest OHLCV bar as the session start and
    the book feed can begin after it.
    """
    if not day.mbp_ts:
        raise ValueError("No MBP10 data")
    i = _bisect_right(day.mbp_ts, ts_ns) - 1
    if i < 0:
        return None, {
            "type": "book",
            "ts_event": None,
            "bids": [[None, 0] for _ in range(10)],
            "asks": [[None, 0] for _ in range(10)],
        }
    bids = [[_price_to_float(day.bid_px[i][j]), _size_to_int(day.bid_sz[i][j])] for j in range(10)]
    asks = [[_price_to_float(day.ask_px[i][j]), _size_to_int(day.ask_sz[i][j])] for j in range(10)]
    return day.mbp_ts[i], {"type": "book", "ts_event": int(day.mbp_ts[i]), "bids": bids, "asks": asks}


def _trades_before(day: LoadedDay, ts_ns: int, limit: int = 60) -> List[Dict[str, Any]]:
    if not day.trd_ts:
        return []
    j = _bisect_right(day.trd_ts, ts_ns)
    i0 = max(0, j - limit)
    out: List[Dict[str, Any]] = []
    for i in range(i0, j):
        out.append(
            {
                "type": "trade",
                "ts_event": int(day.trd_ts[i]),
                "price": _price_to_float(day.trd_px[i]),
                "size": int(day.trd_sz[i]),
            }
        )
    return out


def _candles_window(day: LoadedDay, start_ns: int, end_ns: int) -> List[Dict[str, Any]]:
    """
    Return bars in [start_ns, end_ns] that have FULLY CLOSED by end_ns.

    An OHLCV row is timestamped at its bucket OPEN but its high/low/close summarize the whole
    interval [t, t+tf). Including the bar whose open == end_ns would therefore hand the caller up
    to a full timeframe of future price action (lookahead bias). A bar is only observable once
    t + tf_ns <= end_ns.
    """
    if not day.ohl_ts:
        return []
    tf_ns = _TF_NS.get(day.tf, int(1e9))
    i0 = max(0, _bisect_left(day.ohl_ts, start_ns))
    j = _bisect_right(day.ohl_ts, int(end_ns) - tf_ns)
    out: List[Dict[str, Any]] = []
    for i in range(i0, j):
        out.append(
            {
                "type": "candle",
                "t": int(day.ohl_ts[i]),
                "o": _price_to_float(day.ohl_o[i]),
                "h": _price_to_float(day.ohl_h[i]),
                "l": _price_to_float(day.ohl_l[i]),
                "c": _price_to_float(day.ohl_c[i]),
                "v": int(day.ohl_v[i]),
            }
        )
    return out


def _live_partial_candle(day: LoadedDay, end_ns: int) -> Optional[Dict[str, Any]]:
    """
    The in-progress bar containing end_ns, built only from prints strictly before end_ns.

    The replay stream resumes with trades at ts >= end_ns, so this is exactly the part of the bucket
    the client would otherwise never see after a seek (no lookahead, no double counting).
    """
    tf_ns = _TF_NS.get(day.tf, int(1e9))
    end_ns = int(end_ns)
    bucket = (end_ns // tf_ns) * tf_ns
    i0 = _bisect_left(day.trd_ts, bucket)
    j = _bisect_left(day.trd_ts, end_ns)
    bars = _bars_from_tape(day.trd_ts[i0:j], day.trd_px[i0:j], day.trd_sz[i0:j], tf_ns)
    if not bars:
        return None
    ts, o, h, l, c, v = bars
    return {"t": int(ts[0]), "o": o[0], "h": h[0], "l": l[0], "c": c[0], "v": int(v[0])}


def _resolve_effective_ts(day: LoadedDay, ts_ns: int) -> Tuple[int, Optional[str]]:
    """
    Resolve a requested timestamp to an effective chart timestamp.

    Databento OHLCV can have gaps. We:
    - Error if the requested time is outside the available OHLCV range.
    - Otherwise snap to the latest OHLCV bucket at or before the requested time.
    - Return a warning string if snapping occurred.
    """
    if not day.ohl_ts:
        raise ValueError("No OHLCV data available")
    if ts_ns < day.ohl_ts[0] or ts_ns > day.ohl_ts[-1]:
        raise ValueError("Selected time does not exist in data range.")
    i = _bisect_right(day.ohl_ts, ts_ns) - 1
    if i < 0:
        raise ValueError("Selected time does not exist in data range.")
    eff = int(day.ohl_ts[i])
    if eff != int(ts_ns):
        return eff, f"Exact chart bucket missing; snapped to {eff}."
    return eff, None


def _seekable_end_ns(day: LoadedDay) -> Optional[int]:
    """
    The latest timestamp a snapshot can actually be loaded at.

    bounds() reports the last event of any kind, but book and tape rows routinely run past the
    final OHLCV bar and _resolve_effective_ts refuses anything beyond it. Clamping to the last bar
    is what lets "skip to the end of the day" land on a time that loads instead of a 400.
    """
    if not day.ohl_ts:
        return None
    _lo, hi = day.bounds()
    return min(int(hi), int(day.ohl_ts[-1]))


def _json_for_inline_script(value: Any) -> str:
    """
    Serialize a value for embedding inside an inline <script> block.

    A plain json.dumps is not safe here. Config files are writable through /api/config/save, so a
    stored string containing `</script>` would close the block early and let the rest execute as
    markup -- persistent script injection that survives every reload. Escaping the three sequences
    that can break out of a script element makes the payload inert while keeping it valid JSON
    (JavaScript reads \\u003c as '<').
    """
    if value is None:
        return "null"
    encoded = json.dumps(value)
    return (
        encoded.replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _write_json_atomic(path: Path, data: Any) -> None:
    """
    Write JSON via a temp file plus os.replace.

    A direct write truncates the target first, so an interrupt (or a serialization error partway
    through) left a truncated file that no longer parses -- and the UI silently falls back to
    defaults, losing a hand-built layout with no error shown.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(data, indent=2, sort_keys=True)
    tmp = path.with_name(f"{path.name}.tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


# Configs are written by the browser and read back on every page load, so their shape is validated
# on the way in rather than trusted.
_CONFIG_MAX_BYTES = 1_000_000


def _validate_config_payload(name: str, data: Any) -> Any:
    if data is None:
        raise ValueError("data is required")
    encoded = json.dumps(data)
    if len(encoded.encode("utf-8")) > _CONFIG_MAX_BYTES:
        raise ValueError(f"config too large (limit {_CONFIG_MAX_BYTES} bytes)")
    if name in ("layout", "hotkeys", "commands", "settings") and not isinstance(data, dict):
        raise ValueError(f"{name} config must be a JSON object")
    return data


def _require_same_origin(request: Request) -> None:
    """
    Reject cross-origin writes.

    These endpoints mutate files on disk and are unauthenticated, so any page the user had open
    could POST to localhost:8000 and overwrite their layout, hotkeys or command scripts. Requiring
    the Origin/Referer to match the server's own host blocks that while leaving same-page fetches
    (which send a matching Origin) working.
    """
    origin = request.headers.get("origin") or request.headers.get("referer")
    if not origin:
        return  # same-origin fetches from some clients omit it entirely
    host = request.headers.get("host", "")
    try:
        from urllib.parse import urlparse

        if urlparse(origin).netloc != host:
            raise HTTPException(status_code=403, detail="Cross-origin config writes are not allowed")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=403, detail="Could not verify request origin") from None


WEB_DIST_DIR = PROJECT_ROOT / "web" / "dist"


@APP.get("/app")
@APP.get("/app/{path:path}")
def react_app(path: str = ""):
    """The React UI (build it with `npm run build` in web/). Unknown paths fall back to index.html."""
    from fastapi.responses import FileResponse

    root = WEB_DIST_DIR.resolve()
    index_file = root / "index.html"
    if not index_file.is_file():
        return HTMLResponse(
            "<p>The React UI is not built yet. Run <code>npm install && npm run build</code> in <code>web/</code>.</p>",
            status_code=404,
        )
    if path:
        target = (root / path).resolve()
        if target.is_file() and root in target.parents:
            return FileResponse(target)
    return FileResponse(index_file, headers={"Cache-Control": "no-cache"})


@APP.get("/")
def index():
    # Inject disk-backed config objects into the served HTML (so UI starts in a consistent state).
    def _read_cfg(name: str) -> Optional[Dict[str, Any]]:
        try:
            fname = CONFIGS_ALLOWED.get(name)
            if not fname:
                return None
            CONFIGS_DIR.mkdir(parents=True, exist_ok=True)
            p = CONFIGS_DIR / fname
            if not p.exists():
                return None
            return json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return None

    html = INDEX_HTML
    for placeholder, name in (
        ("__DISK_LAYOUT__", "layout"),
        ("__DISK_HOTKEYS__", "hotkeys"),
        ("__DISK_COMMANDS__", "commands"),
        ("__DISK_SETTINGS__", "settings"),
    ):
        html = html.replace(placeholder, _json_for_inline_script(_read_cfg(name)))
    app_info = {
        "build": _build_id(),
        "data_dir": str(DATA_DIR_DEFAULT),
        "configs_dir": str(CONFIGS_DIR),
        "botruns_dir": str(_botruns_root()),
    }
    html = html.replace("__APP_INFO__", _json_for_inline_script(app_info))
    return HTMLResponse(html)


@functools.lru_cache(maxsize=1)
def _build_id() -> str:
    """Short git commit (with "+local changes" when the tree is dirty), or "unknown" outside git."""
    try:
        root = str(PROJECT_ROOT)
        sha = subprocess.run(
            ["git", "-C", root, "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=2, check=True,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", root, "status", "--porcelain", "--untracked-files=no"],
            capture_output=True, text=True, timeout=2,
        ).stdout.strip()
        return f"{sha} + local changes" if dirty else sha
    except Exception:
        return "unknown"


@APP.get("/api/config/load")
def config_load(name: str = Query(...)):
    fname = CONFIGS_ALLOWED.get(name)
    if not fname:
        raise HTTPException(status_code=400, detail="Unknown config name")
    try:
        CONFIGS_DIR.mkdir(parents=True, exist_ok=True)
        p = CONFIGS_DIR / fname
        if not p.exists():
            return JSONResponse({"name": name, "data": None})
        return JSONResponse({"name": name, "data": json.loads(p.read_text(encoding="utf-8"))})
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


@APP.post("/api/config/save")
async def config_save(request: Request):
    _require_same_origin(request)
    try:
        payload = await request.json()
        name = str(payload.get("name") or "")
        data = payload.get("data")
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {e}") from e
    fname = CONFIGS_ALLOWED.get(name)
    if not fname:
        raise HTTPException(status_code=400, detail="Unknown config name")
    try:
        data = _validate_config_payload(name, data)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    try:
        p = CONFIGS_DIR / fname
        _write_json_atomic(p, data)
        return JSONResponse({"ok": True, "name": name, "path": str(p)})
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


@APP.post("/api/config/save_as")
async def config_save_as(request: Request):
    """
    Save a config JSON payload to a user-chosen filename under Configs/.
    This is used by the Settings UI "Save As…" actions.
    """
    _require_same_origin(request)
    try:
        payload = await request.json()
        kind = str(payload.get("kind") or "").strip().lower()
        filename = payload.get("filename")
        data = payload.get("data")
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {e}") from e

    if kind not in ("layout", "hotkeys", "commands"):
        raise HTTPException(status_code=400, detail="Unknown config kind")
    try:
        safe = _sanitize_cfg_filename(str(filename or ""))
        data = _validate_config_payload(kind, data)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    try:
        p = CONFIGS_DIR / safe
        # Confirm the sanitized name still resolves inside Configs/ before writing.
        if p.resolve().parent != CONFIGS_DIR.resolve():
            raise HTTPException(status_code=400, detail="invalid filename")
        _write_json_atomic(p, data)
        return JSONResponse({"ok": True, "kind": kind, "filename": safe, "path": str(p)})
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


@APP.post("/api/commands/validate")
async def commands_validate(request: Request):
    """
    Validate a DAS-like script string for syntax + allowed vars/commands.
    """
    try:
        payload = await request.json()
        script = str(payload.get("script") or "")
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {e}") from e
    try:
        from Commands import validate_script  # Simulator/Commands.py (local module)

        return JSONResponse(validate_script(script))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


@APP.get("/api/metadata")
def metadata(
    symbol: str = Query(...),
    day: str = Query(...),
    tf: str = Query("1s"),
    data_dir: str = Query(str(DATA_DIR_DEFAULT)),
    tz_name: str = Query(LOCAL_TZ_NAME_DEFAULT),
):
    symbol, day, data_path = _validate_request_params(symbol, day, data_dir)
    real_symbol, real_day, shift_ns = _resolve_replay_target(symbol, day)
    try:
        loaded = _load_day(real_symbol, real_day, data_path, tz_name, tf=tf)
    except Exception as e:
        raise HTTPException(status_code=400, detail=_blind_safe_detail(e, shift_ns)) from e
    lo, hi = loaded.bounds()
    # Echo the REQUESTED symbol/day, not the resolved ones: for a blind alias the real identity
    # must never appear in a response, and the timestamps are moved onto the blind clock.
    return JSONResponse(
        _shift_payload(
            {
                "symbol": symbol,
                "day": day,
                "tz_name": tz_name,
                "data_dir": str(data_path),
                "tf": loaded.tf,
                "start_ns": lo,
                "end_ns": hi,
                # end_ns is the last event of any kind; this is the last one /api/snapshot will accept.
                "seekable_end_ns": _seekable_end_ns(loaded),
                # Only the count, not the array: this used to serialize every bar timestamp for the day
                # (~23k values at 1s), a multi-megabyte response for a "metadata" endpoint.
                "ohlcv_bar_count": len(loaded.ohl_ts),
            },
            shift_ns,
        )
    )


@APP.get("/api/catalog")
def catalog(
    data_dir: str = Query(str(DATA_DIR_DEFAULT)),
    tz_name: str = Query(LOCAL_TZ_NAME_DEFAULT),
    limit: int = Query(250, ge=1, le=2000),
):
    """
    Scan databento_out for applicable days/symbols and return a session list for the UI dropdown.
    Each entry includes the earliest bar timestamp (per symbol/day) in ET for quick "practice" loads.
    """
    try:
        data_path = _resolve_data_dir(data_dir)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    key = (str(data_path), str(tz_name), int(limit))
    now = time.time()
    cached = _CATALOG_CACHE.get(key)
    if cached and (now - float(cached[0])) < _CATALOG_CACHE_TTL_S:
        return JSONResponse(cached[1])

    try:
        from DataCatalog import scan_catalog  # Simulator/DataCatalog.py (local module)

        items = scan_catalog(data_path, tz_name=tz_name)
        if limit:
            items = items[: int(limit)]
        payload: Dict[str, Any] = {
            "data_dir": str(data_path),
            "tz_name": tz_name,
            "items": [
                {
                    "symbol": it.symbol,
                    "day": it.day,
                    "start_ts_ns": int(it.start_ts_ns),
                    "start_et": it.start_et,
                    "label": it.label,
                }
                for it in items
            ],
        }
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    _CATALOG_CACHE[key] = (now, payload)
    return JSONResponse(payload)


# ---------------------------------------------------------------- bot runs
#
# A backtest run exported by rcbot (`python -m rcbot export`) lands in `botruns/<run_id>/`
# as one JSON per session plus an index. Serving it here rather than having the UI read
# files directly keeps the same-origin and path-traversal rules in one place, and means the
# UI does not need to know the layout on disk.


def _botruns_root() -> Path:
    """Sibling of the data directory, so a run and the sessions it replayed live together."""
    return datapaths.BOTRUNS


def _safe_run_dir(run: str) -> Path:
    # `run` reaches the filesystem, so it is restricted to the characters run ids actually
    # use. Rejecting rather than sanitising keeps a mangled id from silently reading the
    # wrong run.
    if not run or not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", run):
        raise HTTPException(status_code=400, detail="bad run id")
    d = _botruns_root() / run
    if not d.is_dir():
        raise HTTPException(status_code=404, detail=f"no such run: {run}")
    return d


_BOT_REVIEW_MAX_BYTES = 100_000
_BOT_REVIEW_LOCK = threading.Lock()


def _read_review_rows(run_dir: Path) -> Dict[str, Dict[str, Any]]:
    """Latest valid review row for each candidate; tolerate an old partial final line."""
    path = run_dir / "reviews.jsonl"
    if not path.is_file():
        return {}
    rows: Dict[str, Dict[str, Any]] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except Exception:
            continue
        candidate_id = str(row.get("candidate_id") or "")
        if candidate_id:
            rows[candidate_id] = row
    return rows


def _write_review_rows(run_dir: Path, rows: Iterable[Dict[str, Any]]) -> None:
    """Atomically replace one run's JSONL review file."""
    path = run_dir / "reviews.jsonl"
    tmp = path.with_name(f"{path.name}.tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def _review_blocking_factors(candidate: Dict[str, Any]) -> List[str]:
    """New exports provide true blockers; old exports fall back to raw failed gates."""
    if "blocking_factors" in candidate:
        raw = candidate.get("blocking_factors") or []
    elif candidate.get("outcome") != "emitted":
        raw = candidate.get("failed_gates") or []
    else:
        raw = []
    return [str(item) for item in raw if str(item)]


def _bot_review_items(run_dir: Path) -> Tuple[List[Dict[str, Any]], int]:
    """Build the run-wide trade and near-miss review queue from session slices."""
    index_path = run_dir / "index.json"
    try:
        meta = json.loads(index_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"bad bot run index: {exc}") from exc

    schema_version = int(meta.get("schema_version") or 1)
    reviews = _read_review_rows(run_dir)
    items: List[Dict[str, Any]] = []
    for entry in meta.get("sessions") or []:
        day = str(entry.get("day") or "")
        symbol = str(entry.get("symbol") or "").upper()
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
            continue
        if not re.fullmatch(r"[A-Z0-9.\-]{1,16}", symbol):
            continue
        session_path = run_dir / f"{day}.{symbol}.json"
        if not session_path.is_file():
            continue
        try:
            session = json.loads(session_path.read_text(encoding="utf-8"))
        except Exception:
            continue

        candidates = session.get("candidates") or []
        by_id = {
            str(c.get("candidate_id")): c
            for c in candidates
            if c.get("candidate_id")
        }
        trades = session.get("trades") or []
        taken_ids = {
            str(t.get("candidate_id")) for t in trades if t.get("candidate_id")
        }

        for trade in trades:
            candidate_id = str(trade.get("candidate_id") or "")
            candidate = by_id.get(candidate_id)
            if not candidate_id or candidate is None:
                continue
            setup_ts = int(candidate.get("ts_ns") or trade.get("entry_ts_ns") or 0)
            entry_ts = int(trade.get("entry_ts_ns") or setup_ts)
            exit_ts = trade.get("exit_ts_ns")
            if exit_ts is None:
                held = float(trade.get("held_seconds") or 0.0)
                exit_ts = entry_ts + int(max(0.0, held) * 1_000_000_000)
            item = {
                "candidate_id": candidate_id,
                "item_type": "trade",
                "day": day,
                "symbol": symbol,
                "ts_ns": setup_ts,
                "before_ts_ns": max(1, setup_ts - 60_000_000_000),
                "after_ts_ns": int(exit_ts) + 60_000_000_000,
                "detector": candidate.get("detector") or trade.get("detector"),
                "grade": candidate.get("grade") or trade.get("grade"),
                "trigger_px": candidate.get("trigger_px") or trade.get("trigger_px"),
                "stop_px": candidate.get("stop_px") or trade.get("stop_px"),
                "target_px": candidate.get("target_px") or trade.get("target_px"),
                "features": candidate.get("features") or {},
                "blocking_factors": [],
                "pnl": trade.get("pnl"),
                "realized_r": trade.get("realized_r"),
                "reason": trade.get("reason"),
                "review": reviews.get(candidate_id),
            }
            items.append(item)

        for candidate in candidates:
            candidate_id = str(candidate.get("candidate_id") or "")
            if not candidate_id or candidate_id in taken_ids:
                continue
            factors = _review_blocking_factors(candidate)
            if not (1 <= len(factors) <= 2):
                continue
            setup_ts = int(candidate.get("ts_ns") or 0)
            items.append(
                {
                    "candidate_id": candidate_id,
                    "item_type": "near_miss",
                    "day": day,
                    "symbol": symbol,
                    "ts_ns": setup_ts,
                    "before_ts_ns": max(1, setup_ts - 60_000_000_000),
                    "after_ts_ns": setup_ts + 120_000_000_000,
                    "detector": candidate.get("detector"),
                    "grade": candidate.get("grade"),
                    "trigger_px": candidate.get("trigger_px"),
                    "stop_px": candidate.get("stop_px"),
                    "target_px": candidate.get("target_px"),
                    "features": candidate.get("features") or {},
                    "blocking_factors": factors,
                    "pnl": None,
                    "realized_r": None,
                    "reason": None,
                    "review": reviews.get(candidate_id),
                }
            )

    items.sort(key=lambda item: (
        str(item["day"]), int(item["ts_ns"]), str(item["symbol"]), str(item["candidate_id"])
    ))
    return items, schema_version


@APP.get("/api/botruns")
def botruns():
    """Every exported run, newest first, with enough summary to choose between them."""
    root = _botruns_root()
    if not root.is_dir():
        return JSONResponse({"root": str(root), "runs": []})

    runs = []
    for d in sorted(root.iterdir()):
        idx = d / "index.json"
        if not d.is_dir() or not idx.is_file():
            continue
        try:
            meta = json.loads(idx.read_text())
        except Exception:
            continue
        sessions = meta.get("sessions") or []
        agg = meta.get("aggregate") or {}
        runs.append(
            {
                "run_id": meta.get("run_id", d.name),
                # Written by rcbot: when the run happened and which parameters were different.
                # Older exports have no title, so fall back to the id rather than a blank row.
                "title": meta.get("title") or meta.get("run_id", d.name),
                "params": meta.get("params"),
                "exported_at": meta.get("exported_at"),
                "stressed": bool(meta.get("stressed")),
                "sessions": len(sessions),
                "trades": sum(int(s.get("trades", 0)) for s in sessions),
                "pnl": round(sum(float(s.get("pnl", 0.0)) for s in sessions), 2),
                "win_rate": agg.get("win_rate"),
                "days": sorted({s.get("day") for s in sessions if s.get("day")}),
            }
        )
    runs.sort(key=lambda r: str(r.get("exported_at") or ""), reverse=True)
    return JSONResponse({"root": str(root), "runs": runs})


@APP.get("/api/botrun")
def botrun(
    run: str = Query(...),
    symbol: str = Query(...),
    day: str = Query(...),
):
    """One session of one run: the trades, the fills, and every candidate considered."""
    d = _safe_run_dir(run)
    sym = str(symbol).strip().upper()
    if not re.fullmatch(r"[A-Z0-9.\-]{1,16}", sym):
        raise HTTPException(status_code=400, detail="bad symbol")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(day).strip()):
        raise HTTPException(status_code=400, detail="bad day")

    path = d / f"{day}.{sym}.json"
    if not path.is_file():
        # Not an error: most sessions in a run have no activity for a given symbol, and the
        # UI asks on every session change.
        return JSONResponse(
            {"run_id": run, "day": day, "symbol": sym,
             "trades": [], "fills": [], "candidates": [], "present": False}
        )
    payload = json.loads(path.read_text())
    payload["present"] = True
    return JSONResponse(payload)


@APP.get("/api/botreviews")
def botreviews(run: str = Query(...)):
    """Run-wide review queue: taken trades and candidates blocked by only 1–2 factors."""
    run_dir = _safe_run_dir(run)
    items, schema_version = _bot_review_items(run_dir)
    return JSONResponse(
        {
            "run_id": run,
            "schema_version": schema_version,
            "complete_blocking_factors": schema_version >= 2,
            "items": items,
        }
    )


@APP.post("/api/botreviews")
async def save_botreview(request: Request):
    """Upsert one human review while keeping one JSONL row per candidate."""
    _require_same_origin(request)
    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}") from exc
    encoded = json.dumps(payload).encode("utf-8")
    if len(encoded) > _BOT_REVIEW_MAX_BYTES:
        raise HTTPException(status_code=400, detail="review too large")

    run = str(payload.get("run") or "")
    candidate_id = str(payload.get("candidate_id") or "")
    note = payload.get("note")
    if not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", candidate_id):
        raise HTTPException(status_code=400, detail="bad candidate id")
    if not isinstance(note, str):
        raise HTTPException(status_code=400, detail="note must be a string")

    run_dir = _safe_run_dir(run)
    with _BOT_REVIEW_LOCK:
        items, _schema_version = _bot_review_items(run_dir)
        item = next((x for x in items if x["candidate_id"] == candidate_id), None)
        if item is None:
            raise HTTPException(status_code=404, detail="candidate is not reviewable in this run")
        rows = _read_review_rows(run_dir)
        row = {
            "run_id": run,
            "candidate_id": candidate_id,
            "item_type": item["item_type"],
            "day": item["day"],
            "symbol": item["symbol"],
            "note": note,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        rows[candidate_id] = row
        _write_review_rows(run_dir, rows.values())
    return JSONResponse({"ok": True, "review": row})


# ---------------------------------------------------------------- blind sessions
#
# A blind session hides WHICH ticker and WHICH day is being replayed, so a practice day cannot be
# recognized (and its outcome remembered). The server hands out an alias symbol (e.g. "SIM-K4Q7")
# plus a fake calendar day, and keeps the real (symbol, day) mapping to itself. Every data endpoint
# resolves the alias server-side and shifts all timestamps by a whole number of weeks, so the
# client -- charts, tape, clock, URL -- genuinely never sees the real date. Time-of-day and weekday
# are preserved exactly (the shift is week-aligned and checked against DST), because intraday
# behaviour depends on them.

_WEEK_NS = 7 * 86400 * 1_000_000_000
_BLIND_ALIAS_PREFIX = "SIM-"
_BLIND_ALIAS_RE = re.compile(r"SIM-[A-Z0-9]{4,8}")
_BLIND_ALIAS_CHARS = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"  # no I/L/O/0/1 lookalikes
_BLIND_LOCK = threading.Lock()
_BLIND_SESSIONS: Dict[str, Dict[str, Any]] = {}


def _practice_root() -> Path:
    """Sibling of botruns: human practice results live next to the bot's."""
    return datapaths.PRACTICESESSIONS


def _blind_dir() -> Path:
    return _practice_root() / "_blind"


def _pick_blind_shift_weeks(real_day: str, tz_name: str = LOCAL_TZ_NAME_DEFAULT) -> int:
    """
    Random backward shift, in whole weeks, that keeps ET wall-clock time identical.

    Week multiples preserve the weekday. Requiring the same UTC offset on both dates keeps
    09:30 ET mapping to 09:30 ET across the shift (i.e. both dates are on the same side of a
    DST transition); otherwise every displayed time would be an hour off.
    """
    if ZoneInfo is None:  # pragma: no cover - zoneinfo is present everywhere we run
        return 104
    try:
        tz = ZoneInfo(tz_name)
    except Exception:  # pragma: no cover
        return 104
    real_noon = datetime.strptime(real_day, "%Y-%m-%d").replace(hour=12, tzinfo=tz)
    for _ in range(200):
        weeks = random.randint(30, 400)
        fake_noon = real_noon - timedelta(weeks=weeks)
        if fake_noon.utcoffset() == real_noon.utcoffset():
            return weeks
    return 104


def _make_blind_session(
    symbol: str,
    day: str,
    start_ts_ns: int,
    tz_name: str = LOCAL_TZ_NAME_DEFAULT,
    jitter_s: int = 600,
) -> Dict[str, Any]:
    """Allocate an alias for (symbol, day) and persist the mapping server-side."""
    weeks = _pick_blind_shift_weeks(day, tz_name)
    shift_ns = weeks * _WEEK_NS
    fake_day = (datetime.strptime(day, "%Y-%m-%d") - timedelta(weeks=weeks)).strftime("%Y-%m-%d")
    # Start-time jitter (always forward, so data exists): even a memorized opening print
    # cannot anchor the session if the first visible moment differs run to run.
    jitter_ns = random.randint(0, max(0, int(jitter_s))) * 1_000_000_000
    start_real = int(start_ts_ns) + jitter_ns
    with _BLIND_LOCK:
        alias = None
        for _ in range(100):
            cand = _BLIND_ALIAS_PREFIX + "".join(random.choice(_BLIND_ALIAS_CHARS) for _ in range(4))
            if cand not in _BLIND_SESSIONS and not (_blind_dir() / f"{cand}.json").exists():
                alias = cand
                break
        if alias is None:  # pragma: no cover - 100 collisions over 29^4 aliases
            raise RuntimeError("could not allocate a blind alias")
        sess = {
            "alias": alias,
            "symbol": str(symbol).upper(),
            "day": str(day),
            "fake_day": fake_day,
            "shift_ns": int(shift_ns),
            "start_ts_ns_real": int(start_real),
            "created_at": datetime.now(timezone.utc).isoformat(),
            "revealed": False,
        }
        _BLIND_SESSIONS[alias] = sess
        d = _blind_dir()
        d.mkdir(parents=True, exist_ok=True)
        _write_json_atomic(d / f"{alias}.json", sess)
    return sess


def _blind_lookup(symbol: str) -> Optional[Dict[str, Any]]:
    """Alias -> session dict, surviving server restarts via the on-disk copy."""
    s = str(symbol or "").strip().upper()
    if not _BLIND_ALIAS_RE.fullmatch(s):
        return None
    with _BLIND_LOCK:
        sess = _BLIND_SESSIONS.get(s)
        if sess is not None:
            return sess
        path = _blind_dir() / f"{s}.json"
        if path.is_file():
            try:
                sess = json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                return None
            _BLIND_SESSIONS[s] = sess
            return sess
    return None


def _save_blind_session(sess: Dict[str, Any]) -> None:
    with _BLIND_LOCK:
        _BLIND_SESSIONS[str(sess["alias"])] = sess
        d = _blind_dir()
        d.mkdir(parents=True, exist_ok=True)
        _write_json_atomic(d / f"{sess['alias']}.json", sess)


def _resolve_replay_target(symbol: str, day: str) -> Tuple[str, str, int]:
    """
    Resolve a (possibly aliased) symbol/day to the real files plus the timestamp shift.

    Returns (real_symbol, real_day, shift_ns) where shift_ns = real_time - blind_time (0 when
    not blind). The client-sent day is ignored for aliases: only the server knows the real one.
    """
    sess = _blind_lookup(symbol)
    if sess is None:
        if str(symbol or "").strip().upper().startswith(_BLIND_ALIAS_PREFIX):
            raise HTTPException(status_code=404, detail=f"unknown blind session: {symbol}")
        return symbol, day, 0
    return str(sess["symbol"]), str(sess["day"]), int(sess["shift_ns"])


# Every timestamp field any data endpoint emits. Shifting at the payload boundary (rather than in
# each endpoint's body) keeps the blind clock impossible to leak by forgetting one field.
_SHIFT_TS_KEYS = frozenset(
    {
        "ts_ns", "ts_event", "t", "ts_requested", "ts_effective", "book_ts",
        "end_effective", "start_ns", "end_ns", "seekable_end_ns", "start_ts_ns",
    }
)


def _shift_payload(obj: Any, shift_ns: int) -> Any:
    """Recursively subtract shift_ns from every known timestamp field (real clock -> blind clock)."""
    if not shift_ns:
        return obj
    if isinstance(obj, list):
        return [_shift_payload(x, shift_ns) for x in obj]
    if isinstance(obj, dict):
        out: Dict[str, Any] = {}
        for k, v in obj.items():
            if k in _SHIFT_TS_KEYS and isinstance(v, (int, float)) and not isinstance(v, bool) and v:
                out[k] = int(v) - int(shift_ns)
            else:
                out[k] = _shift_payload(v, shift_ns)
        return out
    return obj


def _blind_safe_detail(e: Exception, shift_ns: int) -> str:
    """
    Error text safe to send to a blind client. Loader and range errors embed the real day, file
    paths and raw epoch timestamps, any of which identifies the session.
    """
    if not shift_ns:
        return str(e)
    return "blind session data error (identifying detail withheld; check the server log)"


def _format_ns_et(ts_ns: int, tz_name: str = LOCAL_TZ_NAME_DEFAULT) -> str:
    tz = None
    if ZoneInfo is not None:
        try:
            tz = ZoneInfo(tz_name)
        except Exception:
            tz = None
    return datetime.fromtimestamp(int(ts_ns) / 1e9, tz=tz).strftime("%Y-%m-%d %H:%M:%S")


def _practice_day_results() -> Dict[Tuple[str, str], float]:
    """Net practice P&L per real (symbol, day), summed across every finished session."""
    out: Dict[Tuple[str, str], float] = {}
    root = _practice_root()
    if not root.is_dir():
        return out
    for d in sorted(root.iterdir()):
        s = d / "summary.json"
        if not d.is_dir() or not s.is_file():
            continue
        try:
            summary = json.loads(s.read_text(encoding="utf-8"))
        except Exception:
            continue
        for sd in summary.get("session_days") or []:
            key = (str(sd.get("symbol") or "").upper(), str(sd.get("day") or ""))
            if not key[0] or not key[1]:
                continue
            try:
                out[key] = out.get(key, 0.0) + float(sd.get("net") or 0.0)
            except (TypeError, ValueError):
                continue
    return out


def _blind_sample_weights(items: List[Any]) -> List[float]:
    """
    Deliberate-practice sampler: days you lost money on come back around more often, days you
    have never traded come next, and days you already beat come least often. The user cannot
    tell which bucket a draw came from, which is what keeps the "will this day work?" question
    honest.
    """
    history = _practice_day_results()
    weights: List[float] = []
    for it in items:
        key = (str(it.symbol).upper(), str(it.day))
        if key not in history:
            weights.append(2.0)
        elif history[key] < 0:
            weights.append(3.0)
        else:
            weights.append(1.0)
    return weights


@APP.post("/api/blind/start")
async def blind_start(request: Request):
    """
    Pick a random practice session and return only its alias + blind clock. The response
    deliberately contains nothing that identifies the real ticker or date.
    """
    _require_same_origin(request)
    try:
        body = await request.json()
    except Exception:
        body = {}
    if not isinstance(body, dict):
        body = {}
    data_dir = str(body.get("data_dir") or DATA_DIR_DEFAULT)
    tz_name = str(body.get("tz_name") or LOCAL_TZ_NAME_DEFAULT)
    try:
        jitter_s = int(body.get("jitter_s", 600))
    except (TypeError, ValueError):
        jitter_s = 600
    jitter_s = max(0, min(jitter_s, 3600))
    try:
        data_path = _resolve_data_dir(data_dir)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    from DataCatalog import scan_catalog  # Simulator/DataCatalog.py (local module)

    items = scan_catalog(data_path, tz_name=tz_name)
    if not items:
        raise HTTPException(status_code=400, detail="no replayable sessions found in the data directory")
    weights = _blind_sample_weights(items)
    pick = random.choices(items, weights=weights, k=1)[0]
    sess = _make_blind_session(pick.symbol, pick.day, pick.start_ts_ns, tz_name=tz_name, jitter_s=jitter_s)
    fake_start_ns = int(sess["start_ts_ns_real"]) - int(sess["shift_ns"])
    return JSONResponse(
        {
            "alias": sess["alias"],
            "day": sess["fake_day"],
            "ts": _format_ns_et(fake_start_ns, tz_name),
            "start_ts_ns": fake_start_ns,
        }
    )


@APP.post("/api/blind/reveal")
async def blind_reveal(request: Request):
    """De-anonymize one blind session (for the end-of-session review)."""
    _require_same_origin(request)
    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}") from exc
    alias = str(payload.get("alias") or "").strip().upper()
    sess = _blind_lookup(alias)
    if sess is None:
        raise HTTPException(status_code=404, detail=f"unknown blind session: {alias}")
    if not sess.get("revealed"):
        sess = {**sess, "revealed": True, "revealed_at": datetime.now(timezone.utc).isoformat()}
        _save_blind_session(sess)
    return JSONResponse({"alias": alias, "symbol": sess["symbol"], "day": sess["day"]})


# ---------------------------------------------------------------- skill drills
#
# A drill (Simulator/Drills.py) is a short blind replay chosen for one moment a skill needs -- a
# breakout that stalls, a stop that gets hit, an algo pop -- plus the rule that applies there. The
# client gets the alias, the blind clock, a briefing and the times to pause at; labels and outcomes
# stay in the drill record on disk until the drill is finished and graded.
#
# Mining a session takes ~0.1-0.4s, so moments are mined lazily and banked per session under
# practicesessions/_drills/bank. Each drill (and its graded result) is one JSON file beside it.

_DRILL_ID_RE = re.compile(r"dr-\d{8}-\d{6}-[a-z0-9]{4}")
_DRILL_LOCK = threading.Lock()
_DRILL_TAPE_CACHE: "OrderedDict[Any, Any]" = OrderedDict()
_DRILL_TAPE_CACHE_MAX = 4
_DRILL_SEARCH_BUDGET_S = 20.0      # per pass over the corpus while building one drill
_DRILL_SEARCH_MAX_SESSIONS = 60
_DRILL_FRESH_PER_BUILD = 3         # uncached sessions mixed into each search so the bank grows
_DRILL_BOOK_LOADS_PER_BUILD = 3    # MBP-10 loads are the slowest thing a build can do
_DRILL_MAX_FILLS = 500
_DRILL_MAX_PLANS = 100


def _drills_dir() -> Path:
    return _practice_root() / "_drills"


def _drill_bank_dir() -> Path:
    return _drills_dir() / "bank"


def _drill_tape_uncached(symbol: str, day: str, data_dir: Path):
    import Drills  # Simulator/Drills.py (local module)

    path = market_files.resolve(data_dir, day, market_files.TAPE)
    if not path.is_file():
        raise FileNotFoundError(f"Missing parquet: {path}")
    try:
        tab = pq.read_table(path, columns=["ts_event", "price", "size"], filters=[("symbol", "=", symbol)])
    except TypeError:
        tab = pq.read_table(path, columns=["ts_event", "symbol", "price", "size"])
        tab = tab.filter(pc.equal(tab["symbol"], pa.scalar(symbol)))
    ts_col = tab["ts_event"]
    if pa.types.is_timestamp(ts_col.type):
        ts_col = ts_col.cast(pa.timestamp("ns")).cast(pa.int64())
    ts = ts_col.to_numpy().astype(np.int64)
    px_col = tab["price"]
    px = px_col.to_numpy().astype(np.float64)
    if pa.types.is_integer(px_col.type):
        px = px / FIXED_PRICE_SCALE
    sz = tab["size"].to_numpy().astype(np.float64)
    return Drills.make_tape(ts, px, sz)


def _drill_tape(symbol: str, day: str, data_dir: Path):
    key = (symbol, day, str(data_dir))
    return _load_once(
        _DRILL_TAPE_CACHE, key, _DRILL_TAPE_CACHE_MAX, lambda: _drill_tape_uncached(symbol, day, data_dir)
    )


def _drill_mined(symbol: str, day: str, data_dir: Path) -> Dict[str, Any]:
    """Every drillable moment in one session, from the bank or freshly mined (then banked)."""
    import Drills

    path = _drill_bank_dir() / f"{day}.{symbol}.json"
    if path.is_file():
        try:
            mined = json.loads(path.read_text(encoding="utf-8"))
            if mined.get("version") == Drills.MINER_VERSION:
                return mined
        except Exception:
            pass
    tape = _drill_tape(symbol, day, data_dir)
    mined = Drills.mine_tape(tape.ts, tape.px, tape.sz)
    _write_json_atomic(path, mined)
    return mined


def _drill_session_source(data_path: Path, tz_name: str, rng: random.Random):
    """
    Zero-argument factory of (symbol, day, mined) iterators, in random order. A few unmined
    sessions lead every search so the bank keeps growing: a search stops at its first match, so
    sessions placed after the banked ones would almost never be reached. Banked sessions follow
    because they cost nothing. `python Simulator/Drills.py` mines the whole corpus up front.
    """
    from DataCatalog import scan_catalog

    items = scan_catalog(data_path, tz_name=tz_name)
    bank = _drill_bank_dir()
    cached = [it for it in items if (bank / f"{it.day}.{it.symbol}.json").is_file()]
    have = {(it.symbol, it.day) for it in cached}
    fresh = [it for it in items if (it.symbol, it.day) not in have]
    rng.shuffle(cached)
    rng.shuffle(fresh)
    order = fresh[:_DRILL_FRESH_PER_BUILD] + cached + fresh[_DRILL_FRESH_PER_BUILD:]

    def sessions():
        t0 = time.monotonic()
        n = 0
        for it in order:
            if n >= _DRILL_SEARCH_MAX_SESSIONS or time.monotonic() - t0 > _DRILL_SEARCH_BUDGET_S:
                return
            try:
                mined = _drill_mined(it.symbol, it.day, data_path)
            except Exception as e:
                print(f"[warn] drill miner skipped {it.day} {it.symbol}: {e}")
                continue
            n += 1
            yield it.symbol, it.day, mined

    return sessions


def _drill_book_fn(data_path: Path):
    """
    Level 2 facts at chosen instants (spread, a big seller near the inside ask). Returns None per
    instant when the day has no MBP-10 file or the per-build load budget is spent.
    """
    loaded: set = set()

    def fn(symbol: str, day: str, ts_list: List[int]) -> List[Optional[Dict[str, Any]]]:
        if not market_files.resolve(data_path, day, market_files.BOOK).is_file():
            return [None] * len(ts_list)
        if (symbol, day) not in loaded and len(loaded) >= _DRILL_BOOK_LOADS_PER_BUILD:
            return [None] * len(ts_list)
        loaded.add((symbol, day))
        try:
            bt = _load_booktape(symbol, day, data_path)
        except Exception:
            return [None] * len(ts_list)
        mts = np.asarray(bt["mbp_ts"], dtype=np.int64)
        out: List[Optional[Dict[str, Any]]] = []
        for t in ts_list:
            i = int(np.searchsorted(mts, int(t), side="right")) - 1
            if i < 0:
                out.append(None)
                continue
            bid = _price_to_float(bt["bid_px"][i][0])
            asks = []
            for j in range(10):
                p = _price_to_float(bt["ask_px"][i][j])
                s = _size_to_int(bt["ask_sz"][i][j])
                if p and s > 0:
                    asks.append((p, s))
            if not bid or not asks or asks[0][0] <= bid:
                out.append(None)
                continue
            ask = asks[0][0]
            med = float(np.median([s for _, s in asks]))
            wall = next(((p, s) for p, s in asks if p <= ask * 1.02 and s >= max(2000, 5 * med)), None)
            out.append({
                "bid": round(bid, 4), "ask": round(ask, 4), "spread": round(ask - bid, 4),
                "ask_wall": wall is not None,
                "ask_wall_px": round(wall[0], 4) if wall else None,
                "ask_wall_sz": int(wall[1]) if wall else None,
            })
        return out

    return fn


def _drill_records() -> List[Dict[str, Any]]:
    d = _drills_dir()
    if not d.is_dir():
        return []
    out = []
    for p in sorted(d.glob("dr-*.json")):
        try:
            out.append(json.loads(p.read_text(encoding="utf-8")))
        except Exception:
            continue
    return out


def _drill_scores(records: List[Dict[str, Any]]) -> Dict[str, List[float]]:
    """Finished drills' scores per skill, oldest first."""
    out: Dict[str, List[float]] = {}
    for r in sorted(records, key=lambda x: str(x.get("created_at") or "")):
        res = r.get("result")
        if isinstance(res, dict) and res.get("score") is not None:
            out.setdefault(str(r.get("skill")), []).append(float(res["score"]))
    return out


def _drill_path(drill_id: str) -> Path:
    did = str(drill_id or "").strip()
    if not _DRILL_ID_RE.fullmatch(did):
        raise HTTPException(status_code=400, detail="bad drill id")
    return _drills_dir() / f"{did}.json"


def _drill_build(skill: str, data_path: Path, tz_name: str, params: Dict[str, Any]) -> Dict[str, Any]:
    import Drills

    rng = random.Random()
    records = _drill_records()
    scores = _drill_scores(records)
    used = {k for r in records for k in ((r.get("scenario") or {}).get("moment_keys") or [])}
    if skill == "random":
        first = Drills.pick_skill(rng, scores)
        rest = [s for s in Drills.random_skill_ids() if s != first]
        rng.shuffle(rest)
        order = [first] + rest[:3]
    else:
        order = [skill]
    sessions = _drill_session_source(data_path, tz_name, rng)
    book_fn = _drill_book_fn(data_path)
    sc = None
    for sk in order:
        sc = Drills.build_drill(sk, sessions, rng, params, used, book_fn)
        if sc is not None:
            break
    if sc is None:
        if len(order) == 1 and Drills.is_ross_skill(order[0]):
            raise HTTPException(
                status_code=404,
                detail="no replayable Ross trades for this drill: download his sessions, then run "
                       "tools/build_ross_replays.py to rebuild Data/ross_replays/ross_replays.json",
            )
        raise HTTPException(
            status_code=404,
            detail="no session searched had a moment for this drill; try again (each search mines new sessions)",
        )
    sess = _make_blind_session(sc["symbol"], sc["day"], sc["start_ns"], tz_name=tz_name, jitter_s=0)
    shift = int(sess["shift_ns"])
    now = datetime.now(timezone.utc)
    drill_id = f"dr-{now.strftime('%Y%m%d-%H%M%S')}-{''.join(random.choice('abcdefghjkmnpqrstuvwxyz23456789') for _ in range(4))}"
    rec = {
        "drill_id": drill_id,
        "skill": sc["skill"],
        "random": skill == "random",
        "created_at": now.isoformat(),
        "alias": sess["alias"],
        "tz_name": tz_name,
        "data_dir": str(data_path),
        "scenario": sc,
        "result": None,
    }
    with _DRILL_LOCK:
        _write_json_atomic(_drill_path(drill_id), rec)
    view = Drills.public_view(sc, shift)
    return {
        "drill_id": drill_id,
        "alias": sess["alias"],
        "day": sess["fake_day"],
        "ts": _format_ns_et(view["start_ts_ns"], tz_name),
        "random": skill == "random",
        **view,
    }


@APP.get("/api/drills/skills")
def drills_skills():
    """The skill catalog (with the journal lines behind each) plus per-skill drill history."""
    import Drills

    scores = _drill_scores(_drill_records())
    rows = []
    for s in Drills.SKILLS:
        sc = scores.get(s["id"]) or []
        recent = sc[-5:]
        extra: Dict[str, Any] = {}
        if Drills.is_ross_skill(s["id"]):
            n = len(Drills.ross_pool(s["id"]))
            extra = {"available": n, "summary": f"{s['summary']} ({n} replayable entr{'y' if n == 1 else 'ies'})"}
        rows.append({
            **s,
            **extra,
            "attempts": len(sc),
            "last_score": sc[-1] if sc else None,
            "recent_avg": round(sum(recent) / len(recent), 1) if recent else None,
        })
    return JSONResponse({"skills": rows, "defaults": Drills.DEFAULT_PARAMS, "pass_score": Drills.PASS_SCORE})


@APP.post("/api/drills/start")
async def drills_start(request: Request):
    """
    Build a drill for one skill (or "random": weighted toward skills never drilled or scoring low)
    and open it as a blind session. Nothing in the response identifies the stock, the day, or how
    the chosen moment turns out.
    """
    import Drills

    _require_same_origin(request)
    try:
        body = await request.json()
    except Exception:
        body = {}
    if not isinstance(body, dict):
        body = {}
    skill = str(body.get("skill") or "random").strip().lower()
    if skill != "random" and skill not in Drills.SKILL_BY_ID:
        raise HTTPException(status_code=400, detail=f"unknown skill: {skill}")
    tz_name = str(body.get("tz_name") or LOCAL_TZ_NAME_DEFAULT)
    try:
        data_path = _resolve_data_dir(str(body.get("data_dir") or DATA_DIR_DEFAULT))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    params = Drills.clean_params(body.get("params") if isinstance(body.get("params"), dict) else {})
    out = await run_in_threadpool(_drill_build, skill, data_path, tz_name, params)
    return JSONResponse(out)


def _drill_to_real(rows: Any, shift: int, limit: int) -> List[Dict[str, Any]]:
    out = []
    for r in (rows if isinstance(rows, list) else [])[:limit]:
        if not isinstance(r, dict):
            continue
        try:
            ts = int(r.get("ts_ns") or 0)
        except (TypeError, ValueError):
            continue
        if ts <= 0:
            continue
        out.append({**r, "ts_ns": ts + shift})
    return out


def _drill_finish(drill_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
    import Drills

    path = _drill_path(drill_id)
    with _DRILL_LOCK:
        if not path.is_file():
            raise HTTPException(status_code=404, detail=f"no such drill: {drill_id}")
        rec = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(rec.get("result"), dict):
        return rec["result"]
    sc = rec["scenario"]
    sess = _blind_lookup(str(rec.get("alias") or ""))
    if sess is None:
        raise HTTPException(status_code=404, detail="the drill's blind session is gone")
    shift = int(sess["shift_ns"])
    tz_name = str(rec.get("tz_name") or LOCAL_TZ_NAME_DEFAULT)
    fills = _drill_to_real(body.get("fills"), shift, _DRILL_MAX_FILLS)
    plans = _drill_to_real(body.get("plans"), shift, _DRILL_MAX_PLANS)
    answers = body.get("answers") if isinstance(body.get("answers"), dict) else {}
    tape = None
    if sc["mode"] == "trade":
        try:
            tape = _drill_tape(sc["symbol"], sc["day"], Path(rec["data_dir"]))
        except Exception as e:
            print(f"[warn] drill {drill_id}: tape unavailable for grading: {e}")
    report = Drills.grade(
        sc, fills, plans, answers, tape, shift_ns=shift,
        fmt_ts=lambda blind_ns: _format_ns_et(int(blind_ns), tz_name)[11:],
    )
    if not sess.get("revealed"):
        sess = {**sess, "revealed": True, "revealed_at": datetime.now(timezone.utc).isoformat()}
        _save_blind_session(sess)
    hidden = sc.get("hidden") or {}
    report["reveal"] = {
        "alias": rec["alias"],
        "symbol": sc["symbol"],
        "day": sc["day"],
        "start_et": _format_ns_et(int(sc["start_ns"]), tz_name),
        "bucket": hidden.get("bucket"),
        "context": hidden.get("context"),
    }
    report["drill_id"] = drill_id
    rec["result"] = report
    rec["finished_at"] = datetime.now(timezone.utc).isoformat()
    rec["submitted"] = {"fills": len(fills), "plans": plans, "answers": answers}
    with _DRILL_LOCK:
        _write_json_atomic(path, rec)
    return report


@APP.post("/api/drills/finish")
async def drills_finish(request: Request):
    """
    Grade a drill from the user's fills, declared plans and checkpoint answers (all on the blind
    clock), then reveal the session. Finishing twice returns the first grade.
    """
    _require_same_origin(request)
    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="body must be an object")
    out = await run_in_threadpool(_drill_finish, str(body.get("drill_id") or ""), body)
    return JSONResponse(out)


@APP.get("/api/drills/history")
def drills_history(limit: int = Query(50, ge=1, le=500)):
    """Finished drills, newest first. Unfinished drills stay hidden: their sessions are still blind."""
    rows = []
    for r in _drill_records():
        res = r.get("result")
        if not isinstance(res, dict):
            continue
        rows.append({
            "drill_id": r.get("drill_id"),
            "skill": r.get("skill"),
            "name": res.get("name"),
            "created_at": r.get("created_at"),
            "score": res.get("score"),
            "passed": res.get("passed"),
            "symbol": (res.get("reveal") or {}).get("symbol"),
            "day": (res.get("reveal") or {}).get("day"),
        })
    rows.sort(key=lambda x: str(x.get("created_at") or ""), reverse=True)
    return JSONResponse({"drills": rows[:limit]})


# ---------------------------------------------------------------- next setup (from bot runs)


def _botruns_newest_first() -> List[Tuple[str, Path]]:
    """(run_id, run_dir) for every exported run, newest export first."""
    root = _botruns_root()
    if not root.is_dir():
        return []
    rows: List[Tuple[str, str, Path]] = []
    for d in root.iterdir():
        idx = d / "index.json"
        if not d.is_dir() or not idx.is_file():
            continue
        try:
            meta = json.loads(idx.read_text(encoding="utf-8"))
        except Exception:
            continue
        rows.append((str(meta.get("exported_at") or ""), str(meta.get("run_id") or d.name), d))
    rows.sort(reverse=True)
    return [(rid, d) for _, rid, d in rows]


def _load_botrun_session(run_dir: Path, day: str, symbol: str) -> Optional[Dict[str, Any]]:
    path = run_dir / f"{day}.{symbol}.json"
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


@APP.get("/api/next_setup")
def next_setup(
    symbol: str = Query(...),
    day: str = Query(...),
    after_ts_ns: int = Query(..., description="Playhead (blind clock if aliased). Returns the first candidate strictly after it."),
    run: str = Query("", description="Bot run id. Empty = newest run that covers this session."),
    scope: str = Query("emitted", description="emitted | all (all includes rejected candidates)"),
):
    """
    The next detected setup after a point in time, from rcbot's exported candidates.

    Works for blind aliases too: the alias resolves server-side and the returned timestamp is
    on the blind clock, so jumping to the next setup reveals nothing about the real session.
    """
    try:
        symbol = _validate_symbol(symbol)
        day = _validate_day(day)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    scope = (scope or "emitted").strip().lower()
    if scope not in ("emitted", "all"):
        raise HTTPException(status_code=400, detail="scope must be emitted or all")

    real_sym, real_day, shift_ns = _resolve_replay_target(symbol, day)
    after_real = int(after_ts_ns) + shift_ns

    if run:
        run_dirs = [(run, _safe_run_dir(run))]
    else:
        run_dirs = _botruns_newest_first()
    checked = 0
    for run_id, run_dir in run_dirs:
        session = _load_botrun_session(run_dir, real_day, real_sym)
        if session is None:
            continue
        checked += 1
        cands = [
            c for c in (session.get("candidates") or [])
            if isinstance(c, dict) and (scope == "all" or c.get("outcome") == "emitted")
        ]
        cands.sort(key=lambda c: int(c.get("ts_ns") or 0))
        upcoming = [c for c in cands if int(c.get("ts_ns") or 0) > after_real]
        if not upcoming:
            # This run covers the session but has nothing left; a run picked purely for being
            # newer should not shadow an older run that still has candidates ahead.
            continue
        c = upcoming[0]
        return JSONResponse(
            {
                "found": True,
                "run_id": run_id,
                "ts_ns": int(c.get("ts_ns") or 0) - shift_ns,
                "detector": c.get("detector"),
                "outcome": c.get("outcome"),
                "grade": c.get("grade"),
                "remaining": len(upcoming),
            }
        )
    detail = None
    if checked == 0:
        detail = "no bot run covers this session (run `python -m rcbot backtest --detect-only` + export)"
    return JSONResponse({"found": False, "runs_checked": checked, "detail": detail})


# ---------------------------------------------------------------- practice sessions
#
# A practice session is one human sitting: possibly several tickers and several (blind) days.
# The browser posts every fill/load/tag as it happens into an append-only JSONL journal, so the
# results survive refreshes and crashes; ending the session computes the combined statistics,
# de-anonymizes any blind days played, and compares the human's entries against the bot's
# detected setups for the same sessions.

_PRACTICE_LOCK = threading.Lock()
_PRACTICE_ID_RE = re.compile(r"ps-\d{8}-\d{6}-[a-z0-9]{4}")
_PRACTICE_EVENTS_PER_POST = 200
_PRACTICE_FILE_MAX_BYTES = 8_000_000
_PRACTICE_SCRATCH_USD = 0.01          # |net| below this is a scratch, not a win or loss
_PRACTICE_REVENGE_WINDOW_NS = 90 * 1_000_000_000
_COACH_MATCH_WINDOW_NS = 120 * 1_000_000_000


def _practice_session_dir(session_id: str, must_exist: bool = True) -> Path:
    sid = str(session_id or "").strip()
    if not _PRACTICE_ID_RE.fullmatch(sid):
        raise HTTPException(status_code=400, detail="bad practice session id")
    d = _practice_root() / sid
    if must_exist and not d.is_dir():
        raise HTTPException(status_code=404, detail=f"no such practice session: {sid}")
    return d


def _practice_read_events(session_dir: Path) -> List[Dict[str, Any]]:
    path = session_dir / "events.jsonl"
    if not path.is_file():
        return []
    out: List[Dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except Exception:
            continue  # tolerate a torn final line from a crash mid-write
        if isinstance(row, dict):
            out.append(row)
    return out


def _practice_round_trips(fills: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Pair raw fills into round-trip trades per symbol (position 0 -> ... -> 0), mirroring the
    client's average-cost accounting so the summary agrees with what the Positions pane showed.
    A flip (long straight to short) closes one trade and opens the next at the flip price.
    """
    by_symbol: Dict[str, List[Dict[str, Any]]] = {}
    for f in fills:
        sym = str(f.get("symbol") or "").upper()
        if not sym:
            continue
        by_symbol.setdefault(sym, []).append(f)

    trades: List[Dict[str, Any]] = []
    for sym, fs in by_symbol.items():
        fs = sorted(fs, key=lambda x: int(x.get("ts_ns") or 0))
        shares = 0
        avg_cost: Optional[float] = None
        cur: Optional[Dict[str, Any]] = None

        def _open_trade(ts_ns: int, direction: str) -> Dict[str, Any]:
            return {
                "symbol": sym, "direction": direction, "entry_ts_ns": int(ts_ns),
                "exit_ts_ns": None, "gross": 0.0, "fees": 0.0, "net": 0.0,
                "max_shares": 0, "fills": 0, "tags": [],
            }

        for f in fs:
            try:
                qty = int(f.get("qty") or 0)
                px = float(f.get("price") or 0.0)
                fee = float(f.get("fee") or 0.0)
            except (TypeError, ValueError):
                continue
            side = str(f.get("side") or "BUY").upper()
            ts_ns = int(f.get("ts_ns") or 0)
            if qty <= 0 or px <= 0:
                continue
            delta = qty if side == "BUY" else -qty

            if shares == 0:
                cur = _open_trade(ts_ns, "long" if delta > 0 else "short")
                trades.append(cur)
                avg_cost = px
            if cur is not None:
                cur["fees"] += fee
                cur["fills"] += 1

            prev = shares
            nxt = shares + delta
            if prev != 0 and ((prev > 0) == (delta > 0)):
                # adding in the same direction: weighted average cost
                avg_cost = ((abs(prev) * float(avg_cost or px)) + (qty * px)) / max(1, abs(nxt))
            elif prev != 0:
                # reducing / closing / flipping
                close_qty = min(qty, abs(prev))
                sign = 1 if prev > 0 else -1
                if cur is not None:
                    cur["gross"] += close_qty * (px - float(avg_cost or px)) * sign
                if nxt == 0:
                    if cur is not None:
                        cur["exit_ts_ns"] = ts_ns
                        cur = None
                    avg_cost = None
                elif (prev > 0) != (nxt > 0):
                    # flipped through zero: end the old trade, open the next at the flip price
                    if cur is not None:
                        cur["exit_ts_ns"] = ts_ns
                    cur = _open_trade(ts_ns, "long" if nxt > 0 else "short")
                    trades.append(cur)
                    avg_cost = px
                    cur["fees"] += 0.0  # fee already booked on the closing trade
                    cur["fills"] += 1
            shares = nxt
            if cur is not None:
                cur["max_shares"] = max(int(cur["max_shares"]), abs(shares))

        # a still-open position at session end is treated as exiting valueless movement: keep the
        # trade with exit_ts_ns=None so the summary can flag it rather than hide it
    for t in trades:
        t["net"] = round(float(t["gross"]) - float(t["fees"]), 6)
        t["gross"] = round(float(t["gross"]), 6)
        t["fees"] = round(float(t["fees"]), 6)
        if t["exit_ts_ns"] is not None:
            t["hold_s"] = round((int(t["exit_ts_ns"]) - int(t["entry_ts_ns"])) / 1e9, 3)
        else:
            t["hold_s"] = None
    trades.sort(key=lambda t: int(t["entry_ts_ns"]))
    return trades


def _attach_tags(trades: List[Dict[str, Any]], tag_events: List[Dict[str, Any]]) -> None:
    """A tag lands on the trade whose lifetime contains it, else the nearest earlier trade."""
    for ev in tag_events:
        tag = str(ev.get("tag") or "").strip()
        if not tag:
            continue
        ts = int(ev.get("ts_ns") or 0)
        sym = str(ev.get("symbol") or "").upper()
        candidates = [t for t in trades if not sym or t["symbol"] == sym]
        target = None
        for t in candidates:
            end = t["exit_ts_ns"] if t["exit_ts_ns"] is not None else None
            if int(t["entry_ts_ns"]) <= ts and (end is None or ts <= int(end) + 1):
                target = t
        if target is None:
            earlier = [t for t in candidates if int(t["entry_ts_ns"]) <= ts]
            target = earlier[-1] if earlier else (candidates[0] if candidates else None)
        if target is not None and tag not in target["tags"]:
            target["tags"].append(tag)


def _agg_trades(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    closed = [t for t in trades if t["exit_ts_ns"] is not None]
    wins = [t for t in closed if t["net"] > _PRACTICE_SCRATCH_USD]
    losses = [t for t in closed if t["net"] < -_PRACTICE_SCRATCH_USD]
    scratches = [t for t in closed if abs(t["net"]) <= _PRACTICE_SCRATCH_USD]
    gross_win = sum(t["net"] for t in wins)
    gross_loss = -sum(t["net"] for t in losses)
    decisive = len(wins) + len(losses)
    return {
        "trades": len(trades),
        "closed": len(closed),
        "wins": len(wins),
        "losses": len(losses),
        "scratches": len(scratches),
        "win_rate": round(len(wins) / decisive, 4) if decisive else None,
        "gross": round(sum(t["gross"] for t in trades), 2),
        "fees": round(sum(t["fees"] for t in trades), 2),
        "net": round(sum(t["net"] for t in trades), 2),
        "avg_win": round(gross_win / len(wins), 2) if wins else None,
        "avg_loss": round(-gross_loss / len(losses), 2) if losses else None,
        "profit_factor": round(gross_win / gross_loss, 3) if gross_loss > 1e-9 else None,
        "largest_win": round(max((t["net"] for t in closed), default=0.0), 2) if closed else None,
        "largest_loss": round(min((t["net"] for t in closed), default=0.0), 2) if closed else None,
    }


def _discipline_stats(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    The stats that measure the trader rather than the trades: revenge entries (re-entering the
    same symbol within seconds of a losing exit), holding losers longer than winners, and the
    worst losing streak.
    """
    closed = sorted((t for t in trades if t["exit_ts_ns"] is not None), key=lambda t: int(t["entry_ts_ns"]))
    revenge = 0
    last_losing_exit: Dict[str, int] = {}
    for t in closed:
        prev_exit = last_losing_exit.get(t["symbol"])
        if prev_exit is not None and 0 <= int(t["entry_ts_ns"]) - prev_exit <= _PRACTICE_REVENGE_WINDOW_NS:
            revenge += 1
        if t["net"] < -_PRACTICE_SCRATCH_USD:
            last_losing_exit[t["symbol"]] = int(t["exit_ts_ns"])

    win_holds = [t["hold_s"] for t in closed if t["net"] > _PRACTICE_SCRATCH_USD and t["hold_s"] is not None]
    loss_holds = [t["hold_s"] for t in closed if t["net"] < -_PRACTICE_SCRATCH_USD and t["hold_s"] is not None]

    max_consec_losses = 0
    streak = 0
    for t in closed:
        if t["net"] < -_PRACTICE_SCRATCH_USD:
            streak += 1
            max_consec_losses = max(max_consec_losses, streak)
        elif t["net"] > _PRACTICE_SCRATCH_USD:
            streak = 0
    return {
        "revenge_trades": revenge,
        "avg_hold_win_s": round(sum(win_holds) / len(win_holds), 1) if win_holds else None,
        "avg_hold_loss_s": round(sum(loss_holds) / len(loss_holds), 1) if loss_holds else None,
        "max_consecutive_losses": max_consec_losses,
    }


def _practice_symbol_day_map(events: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """
    Displayed symbol -> {symbol, day, shift_ns, alias?} with blind aliases resolved to the real
    session. `day` for a plain load is whatever the load event carried.
    """
    out: Dict[str, Dict[str, Any]] = {}
    for ev in events:
        if str(ev.get("type")) != "load":
            continue
        sym = str(ev.get("symbol") or "").upper()
        if not sym:
            continue
        sess = _blind_lookup(sym)
        if sess is not None:
            out[sym] = {
                "symbol": str(sess["symbol"]).upper(),
                "day": str(sess["day"]),
                "shift_ns": int(sess["shift_ns"]),
                "alias": sym,
            }
        else:
            out[sym] = {"symbol": sym, "day": str(ev.get("day") or ""), "shift_ns": 0, "alias": None}
    return out


def _practice_coach(
    trades: List[Dict[str, Any]],
    symbol_map: Dict[str, Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    Compare the human's entries with rcbot's emitted candidates for every session traded:
    which detected setups were taken (and how late), which were missed, and how many entries
    matched no detected setup at all.
    """
    out: List[Dict[str, Any]] = []
    for disp_sym, info in symbol_map.items():
        real_sym, real_day, shift_ns = info["symbol"], info["day"], int(info["shift_ns"])
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", real_day or ""):
            continue
        session = None
        run_id = None
        for rid, run_dir in _botruns_newest_first():
            session = _load_botrun_session(run_dir, real_day, real_sym)
            if session is not None:
                run_id = rid
                break
        if session is None:
            continue
        cands = sorted(
            (int(c.get("ts_ns") or 0) for c in (session.get("candidates") or []) if c.get("outcome") == "emitted"),
        )
        entries = sorted(
            int(t["entry_ts_ns"]) + shift_ns  # blind clock -> real clock
            for t in trades
            if t["symbol"] == disp_sym
        )
        taken = 0
        delays_s: List[float] = []
        unmatched_entries = set(entries)
        for c_ts in cands:
            best = None
            for e_ts in entries:
                if abs(e_ts - c_ts) <= _COACH_MATCH_WINDOW_NS and (best is None or abs(e_ts - c_ts) < abs(best - c_ts)):
                    best = e_ts
            if best is not None:
                taken += 1
                delays_s.append((best - c_ts) / 1e9)
                unmatched_entries.discard(best)
        out.append(
            {
                "symbol": real_sym,
                "day": real_day,
                "alias": info.get("alias"),
                "run_id": run_id,
                "setups_detected": len(cands),
                "setups_taken": taken,
                "setups_missed": len(cands) - taken,
                "off_script_entries": len(unmatched_entries),
                "avg_entry_delay_s": round(sum(delays_s) / len(delays_s), 1) if delays_s else None,
            }
        )
    return out


def _practice_stats(events: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Combined statistics for one practice session (all symbols and days it touched)."""
    fills = [e for e in events if str(e.get("type")) == "fill"]
    tag_events = [e for e in events if str(e.get("type")) == "tag"]
    trades = _practice_round_trips(fills)
    _attach_tags(trades, tag_events)
    symbol_map = _practice_symbol_day_map(events)

    per_symbol: Dict[str, Dict[str, Any]] = {}
    for sym in sorted({t["symbol"] for t in trades}):
        per_symbol[sym] = _agg_trades([t for t in trades if t["symbol"] == sym])
    per_tag: Dict[str, Dict[str, Any]] = {}
    all_tags = sorted({tag for t in trades for tag in t["tags"]})
    for tag in all_tags:
        per_tag[tag] = _agg_trades([t for t in trades if tag in t["tags"]])

    closed = [t for t in trades if t["exit_ts_ns"] is not None]
    equity = []
    cum = 0.0
    for t in sorted(closed, key=lambda t: int(t["exit_ts_ns"])):
        cum += t["net"]
        equity.append(round(cum, 2))

    session_days = []
    for disp_sym, info in symbol_map.items():
        sym_trades = [t for t in trades if t["symbol"] == disp_sym]
        if not sym_trades:
            continue
        session_days.append(
            {
                "symbol": info["symbol"],
                "day": info["day"],
                "alias": info.get("alias"),
                "net": round(sum(t["net"] for t in sym_trades), 2),
                "trades": len(sym_trades),
            }
        )

    totals = _agg_trades(trades)
    totals["fills"] = len(fills)
    totals["open_at_end"] = len(trades) - len(closed)
    return {
        "totals": totals,
        "discipline": _discipline_stats(trades),
        "equity_curve": equity,
        "per_symbol": per_symbol,
        "per_tag": per_tag,
        "session_days": session_days,
        "coach": _practice_coach(trades, symbol_map),
        "trades": trades,
    }


@APP.post("/api/practice/start")
async def practice_start(request: Request):
    _require_same_origin(request)
    try:
        body = await request.json()
    except Exception:
        body = {}
    if not isinstance(body, dict):
        body = {}
    title = str(body.get("title") or "").strip()[:120]
    now = datetime.now(timezone.utc)
    sid = f"ps-{now.strftime('%Y%m%d-%H%M%S')}-" + "".join(random.choice("abcdefghjkmnpqrstuvwxyz23456789") for _ in range(4))
    d = _practice_session_dir(sid, must_exist=False)
    d.mkdir(parents=True, exist_ok=True)
    meta = {
        "session_id": sid,
        "title": title or None,
        "started_at": now.isoformat(),
        "ended_at": None,
    }
    _write_json_atomic(d / "meta.json", meta)
    return JSONResponse(meta)


@APP.post("/api/practice/event")
async def practice_event(request: Request):
    """Append events (fills, loads, tags, notes) to a session's JSONL journal."""
    _require_same_origin(request)
    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}") from exc
    d = _practice_session_dir(str(payload.get("session") or ""))
    events = payload.get("events")
    if not isinstance(events, list) or not events:
        raise HTTPException(status_code=400, detail="events must be a non-empty list")
    if len(events) > _PRACTICE_EVENTS_PER_POST:
        raise HTTPException(status_code=400, detail=f"too many events in one post (max {_PRACTICE_EVENTS_PER_POST})")
    for ev in events:
        if not isinstance(ev, dict) or not str(ev.get("type") or "").strip():
            raise HTTPException(status_code=400, detail="every event must be an object with a type")
    path = d / "events.jsonl"
    received_at = datetime.now(timezone.utc).isoformat()
    with _PRACTICE_LOCK:
        if path.is_file() and path.stat().st_size > _PRACTICE_FILE_MAX_BYTES:
            raise HTTPException(status_code=400, detail="practice journal is full; end the session")
        with open(path, "a", encoding="utf-8") as fh:
            for ev in events:
                row = {**ev, "received_at": received_at}
                fh.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    return JSONResponse({"ok": True, "appended": len(events)})


@APP.post("/api/practice/end")
async def practice_end(request: Request):
    """Close a session: compute combined stats, de-anonymize blind days, persist the summary."""
    _require_same_origin(request)
    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {exc}") from exc
    d = _practice_session_dir(str(payload.get("session") or ""))
    events = _practice_read_events(d)
    summary = _practice_stats(events)

    reveals = []
    for sd in summary["session_days"]:
        alias = sd.get("alias")
        if not alias:
            continue
        sess = _blind_lookup(alias)
        if sess is not None and not sess.get("revealed"):
            _save_blind_session({**sess, "revealed": True, "revealed_at": datetime.now(timezone.utc).isoformat()})
        reveals.append({"alias": alias, "symbol": sd["symbol"], "day": sd["day"]})
    summary["blind_reveals"] = reveals

    meta_path = d / "meta.json"
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except Exception:
        meta = {"session_id": d.name}
    if not meta.get("ended_at"):
        meta["ended_at"] = datetime.now(timezone.utc).isoformat()
        _write_json_atomic(meta_path, meta)
    summary["meta"] = meta
    _write_json_atomic(d / "summary.json", summary)
    return JSONResponse(summary)


@APP.get("/api/practice/sessions")
def practice_sessions():
    """Every practice session, newest first, with enough summary to build a progress view."""
    root = _practice_root()
    if not root.is_dir():
        return JSONResponse({"root": str(root), "sessions": []})
    rows = []
    for d in sorted(root.iterdir(), reverse=True):
        if not d.is_dir() or not _PRACTICE_ID_RE.fullmatch(d.name):
            continue
        try:
            meta = json.loads((d / "meta.json").read_text(encoding="utf-8"))
        except Exception:
            meta = {"session_id": d.name}
        row = {
            "session_id": d.name,
            "title": meta.get("title"),
            "started_at": meta.get("started_at"),
            "ended_at": meta.get("ended_at"),
        }
        try:
            summary = json.loads((d / "summary.json").read_text(encoding="utf-8"))
            totals = summary.get("totals") or {}
            row.update({
                "net": totals.get("net"),
                "trades": totals.get("trades"),
                "win_rate": totals.get("win_rate"),
                "days": len(summary.get("session_days") or []),
            })
        except Exception:
            pass
        rows.append(row)
    return JSONResponse({"root": str(root), "sessions": rows})


@APP.get("/api/practice/session")
def practice_session(id: str = Query(...)):
    """One session in full: metadata plus statistics (live-computed if it has not ended)."""
    d = _practice_session_dir(id)
    try:
        meta = json.loads((d / "meta.json").read_text(encoding="utf-8"))
    except Exception:
        meta = {"session_id": d.name}
    summary_path = d / "summary.json"
    if summary_path.is_file() and meta.get("ended_at"):
        try:
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
        except Exception:
            summary = _practice_stats(_practice_read_events(d))
    else:
        summary = _practice_stats(_practice_read_events(d))
    return JSONResponse({"meta": meta, "summary": summary})


@APP.get("/api/news")
def news(
    symbol: str = Query(...),
    day: str = Query(...),
    data_dir: str = Query(str(DATA_DIR_DEFAULT)),
    tz_name: str = Query(LOCAL_TZ_NAME_DEFAULT),
):
    """
    Return all breaking-news items for a (symbol, day), sorted ascending by publish time.

    The UI fetches this once per load and reveals each headline as the replay playhead reaches
    its ts_ns, so catalysts appear in sync with the book/tape/chart (and across popped-out tabs).
    Optional dataset: returns an empty list when news.<DAY>.parquet is absent.
    """
    symbol, day, data_path = _validate_request_params(symbol, day, data_dir)
    real_symbol, real_day, shift_ns = _resolve_replay_target(symbol, day)
    if shift_ns:
        # Headlines name the company outright; no amount of timestamp shifting hides that.
        # Blind sessions get no news rather than a leaky redaction.
        return JSONResponse({"symbol": symbol, "day": day, "count": 0, "items": [], "blind": True})
    try:
        items = _load_news(real_symbol, real_day, data_path)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    et_tz = None
    if ZoneInfo is not None:
        try:
            et_tz = ZoneInfo(tz_name)
        except Exception:
            et_tz = None

    out = []
    for it in items:
        et = ""
        if et_tz is not None:
            try:
                et = datetime.fromtimestamp(it["ts_ns"] / 1e9, tz=et_tz).strftime("%Y-%m-%d %H:%M:%S")
            except Exception:
                et = ""
        out.append({**it, "et": et})

    return JSONResponse({"symbol": symbol, "day": day, "count": len(out), "items": out})


@APP.get("/api/snapshot")
def snapshot(
    symbol: str = Query(...),
    day: str = Query(...),
    ts: Optional[str] = Query(None, description="Datetime string interpreted in tz_name unless explicit offset/Z is provided."),
    ts_ns: Optional[int] = Query(None, description="UTC epoch ns. If provided, overrides ts."),
    tf: str = Query("1s"),
    data_dir: str = Query(str(DATA_DIR_DEFAULT)),
    tz_name: str = Query(LOCAL_TZ_NAME_DEFAULT),
):
    symbol, day, data_path = _validate_request_params(symbol, day, data_dir)
    real_symbol, real_day, shift_ns = _resolve_replay_target(symbol, day)
    try:
        loaded = _load_day(real_symbol, real_day, data_path, tz_name, tf=tf)
        if ts_ns is None:
            if ts is None:
                raise ValueError("Provide either ts or ts_ns")
            ts_ns = _parse_ts_et_to_ns(ts, tz_name)
        else:
            ts_ns = int(ts_ns)
        # A blind client speaks in its shifted clock; translate to the real one for lookups.
        ts_ns += shift_ns
    except Exception as e:
        raise HTTPException(status_code=400, detail=_blind_safe_detail(e, shift_ns)) from e

    try:
        # Range validation only. The snapped bucket start is NOT used as the playhead: snapping it
        # rewound the clock by up to a full timeframe (five minutes on a 5m chart) while the book and
        # tape stayed at the requested time, so the three panes disagreed about "now". /api/stream
        # already starts at the exact requested time; the snapshot now matches it.
        _snapped, warn = _resolve_effective_ts(loaded, ts_ns)
    except Exception as e:
        raise HTTPException(status_code=400, detail=_blind_safe_detail(e, shift_ns)) from e
    if shift_ns and warn:
        warn = "Exact chart bucket missing; snapped to an earlier bar."

    playhead_ns = int(ts_ns)

    # Book and tape are continuous and need no bucket snapping.
    ts_book, book = _book_at_or_before(loaded, playhead_ns)
    trades = _trades_before(loaded, playhead_ns, limit=60)

    # Chart context: show at least 20 bars prior (when available), regardless of TF.
    tf_ns = _TF_NS.get(loaded.tf, int(1e9))
    window_start = max(
        loaded.ohl_ts[0] if loaded.ohl_ts else playhead_ns,
        playhead_ns - int(20 * tf_ns),
    )
    # _candles_window excludes any bar still in progress at playhead_ns.
    candles = _candles_window(loaded, window_start, playhead_ns)

    return JSONResponse(
        _shift_payload(
            {
                "ts_requested": int(ts_ns),
                "ts_effective": playhead_ns,
                "book": book,
                "trades": trades,
                "candles": candles,
                "book_ts": int(ts_book) if ts_book is not None else None,
                "tf": loaded.tf,
                "warning": warn,
            },
            shift_ns,
        )
    )


@APP.get("/api/candles_window")
def candles_window(
    symbol: str = Query(...),
    day: str = Query(...),
    end_ts_ns: int = Query(..., description="UTC epoch ns. Window ends at the latest OHLCV bucket at or before this time."),
    tf: str = Query("1s"),
    bars: int = Query(500, ge=1, le=5000, description="Number of bars to include (lookback)."),
    data_dir: str = Query(str(DATA_DIR_DEFAULT)),
    tz_name: str = Query(LOCAL_TZ_NAME_DEFAULT),
):
    """
    Return a candles-only window of bars that have closed at or before end_ts_ns.
    Useful for zooming/panning back without loading book/trades.
    """
    symbol, day, data_path = _validate_request_params(symbol, day, data_dir)
    real_symbol, real_day, shift_ns = _resolve_replay_target(symbol, day)
    try:
        loaded = _load_day(real_symbol, real_day, data_path, tz_name, tf=tf)
        end_ts_ns = int(end_ts_ns) + shift_ns
    except Exception as e:
        raise HTTPException(status_code=400, detail=_blind_safe_detail(e, shift_ns)) from e

    try:
        # Range validation only; see the note in /api/snapshot about not snapping the playhead.
        _snapped, warn = _resolve_effective_ts(loaded, end_ts_ns)
    except Exception as e:
        raise HTTPException(status_code=400, detail=_blind_safe_detail(e, shift_ns)) from e
    if shift_ns and warn:
        warn = "Exact chart bucket missing; snapped to an earlier bar."

    tf_ns = _TF_NS.get(loaded.tf, int(1e9))
    end_ns = int(end_ts_ns)
    start_ns = max(loaded.ohl_ts[0] if loaded.ohl_ts else end_ns, end_ns - int(bars) * tf_ns)
    candles = _candles_window(loaded, start_ns, end_ns)
    return JSONResponse(
        _shift_payload(
            {
                "tf": loaded.tf,
                "end_effective": end_ns,
                "warning": warn,
                "candles": candles,
                "live": _live_partial_candle(loaded, end_ns),
            },
            shift_ns,
        )
    )


@APP.get("/api/warm")
def warm(
    symbol: str = Query(...),
    day: str = Query(...),
    tfs: str = Query("1s,10s,1m,5m", description="Comma-separated timeframes to preload into the in-memory cache."),
    data_dir: str = Query(str(DATA_DIR_DEFAULT)),
    tz_name: str = Query(LOCAL_TZ_NAME_DEFAULT),
):
    """
    Warm the in-memory cache for a (symbol, day): load the book/tape once plus each requested
    timeframe's OHLCV. Intended to be called fire-and-forget right after a snapshot loads so the
    first Play (and any timeframe switch) does not block on a multi-second parquet read.

    This is a sync endpoint, so FastAPI runs it in a worker thread and it won't stall the event loop.
    """
    symbol, day, dd = _validate_request_params(symbol, day, data_dir)
    real_symbol, real_day, _shift_ns = _resolve_replay_target(symbol, day)
    requested = [t.strip() for t in str(tfs).split(",") if t.strip() in _TF_NS]
    if not requested:
        requested = ["1s"]
    loaded: Dict[str, Any] = {}
    errors: Dict[str, str] = {}
    try:
        _load_booktape(real_symbol, real_day, dd)
        loaded["booktape"] = True
    except Exception as e:
        errors["booktape"] = _blind_safe_detail(e, _shift_ns)
    for t in requested:
        try:
            d = _load_day(real_symbol, real_day, dd, tz_name, tf=t)
            loaded[t] = len(d.ohl_ts)
        except Exception as e:
            errors[t] = _blind_safe_detail(e, _shift_ns)
    return JSONResponse({"symbol": symbol, "day": day, "loaded": loaded, "errors": errors})


async def _aiter_stream(
    day: LoadedDay,
    start_ts_ns: int,
    speed: float,
    request: Request,
    what: str,
    max_idle_s: float = MAX_IDLE_SLEEP_S_DEFAULT,
    shift_ns: int = 0,
) -> Iterable[bytes]:
    """
    Server-sent event stream.
    what:
      - "all": book + trades + candles
      - "booktrades": book + trades only
      - "candles": candles only
    max_idle_s: clamp the wall-clock wait between consecutive events (0/None disables). Long dead
      gaps fast-forward instead of stalling the UI; timestamps still advance to the true next event.
    """
    what = (what or "all").strip().lower()
    if what not in ("all", "booktrades", "candles"):
        what = "all"
    # Start indices
    i_b = _bisect_left(day.mbp_ts, start_ts_ns) if what in ("all", "booktrades") else len(day.mbp_ts)
    i_t = _bisect_left(day.trd_ts, start_ts_ns) if (day.trd_ts and what in ("all", "booktrades")) else len(day.trd_ts)
    # Candles are emitted at bucket CLOSE (t + tf_ns), never at bucket open, so the client can
    # never see a completed bar before the replay clock has passed through it. Start at the first
    # bar that closes strictly after start_ts_ns (earlier bars were already sent in the snapshot).
    tf_ns = _TF_NS.get(day.tf, int(1e9))
    i_c = (
        _bisect_right(day.ohl_ts, int(start_ts_ns) - tf_ns)
        if (day.ohl_ts and what in ("all", "candles"))
        else len(day.ohl_ts)
    )

    prev_ts = start_ts_ns

    def emit(obj: Dict[str, Any]) -> bytes:
        return f"data: {json.dumps(obj, separators=(',',':'))}\n\n".encode("utf-8")

    # Blind sessions: every emitted timestamp moves onto the blind clock (real - shift_ns), so a
    # blind client never receives a real epoch time. Pacing below still uses real deltas.
    def _book_msg(i: int) -> Dict[str, Any]:
        bids = [[_price_to_float(day.bid_px[i][j]), _size_to_int(day.bid_sz[i][j])] for j in range(10)]
        asks = [[_price_to_float(day.ask_px[i][j]), _size_to_int(day.ask_sz[i][j])] for j in range(10)]
        return {"type": "book", "ts_event": int(day.mbp_ts[i]) - shift_ns, "bids": bids, "asks": asks}

    def _trade_msg(i: int) -> Dict[str, Any]:
        return {
            "type": "trade",
            "ts_event": int(day.trd_ts[i]) - shift_ns,
            "price": _price_to_float(day.trd_px[i]),
            "size": int(day.trd_sz[i]),
        }

    def _candle_msg(i: int) -> Dict[str, Any]:
        return {
            "type": "candle",
            # ts_event is the bar's CLOSE, i.e. the moment this bar became observable. Candles used
            # to carry no ts_event at all, so the client could not advance its playhead from them and
            # had to buffer every bar until an unrelated book/trade event moved the clock forward.
            "ts_event": int(day.ohl_ts[i]) + tf_ns - shift_ns,
            "t": int(day.ohl_ts[i]) - shift_ns,
            "o": _price_to_float(day.ohl_o[i]),
            "h": _price_to_float(day.ohl_h[i]),
            "l": _price_to_float(day.ohl_l[i]),
            "c": _price_to_float(day.ohl_c[i]),
            "v": int(day.ohl_v[i]),
        }

    while True:
        if await request.is_disconnected():
            return
        next_ts = None
        src = None
        if i_b < len(day.mbp_ts):
            next_ts = day.mbp_ts[i_b]
            src = "b"
        if i_t < len(day.trd_ts):
            ts = day.trd_ts[i_t]
            if next_ts is None or ts < next_ts:
                next_ts = ts
                src = "t"
        if i_c < len(day.ohl_ts):
            ts = day.ohl_ts[i_c] + tf_ns
            if next_ts is None or ts < next_ts:
                next_ts = ts
                src = "c"

        if next_ts is None or src is None:
            yield emit({"type": "eos"})
            return

        # Sleep scaled by speed, clamped to keep UI responsive
        dt_ns = max(0, int(next_ts) - int(prev_ts))
        prev_ts = int(next_ts)
        sleep_s = (dt_ns / 1e9) / max(0.0001, float(speed))
        # Clamp long dead gaps so the UI fast-forwards instead of freezing (timestamp still jumps).
        if max_idle_s and max_idle_s > 0 and sleep_s > max_idle_s:
            sleep_s = float(max_idle_s)
        # IMPORTANT: keep stream "real-time" relative to speed.
        # We chunk long sleeps to stay responsive, but we must pay back the full sleep.
        remaining = float(sleep_s)
        while remaining > 0:
            if await request.is_disconnected():
                return
            chunk = 0.25 if remaining > 0.25 else remaining
            await asyncio.sleep(chunk)
            remaining -= chunk

        # Performance: batch all events that share the same timestamp into a single SSE message.
        # Bursty moments often have many events with dt=0; emitting them one-by-one overwhelms the browser
        # event loop and causes visible "freezes" followed by catch-up jumps.
        items: List[Dict[str, Any]] = []
        ts0 = int(next_ts)
        # Preserve the same deterministic tie ordering as the single-event stream: book, then trade, then candle.
        if what in ("all", "booktrades"):
            while i_b < len(day.mbp_ts) and int(day.mbp_ts[i_b]) == ts0:
                items.append(_book_msg(i_b))
                i_b += 1
            while i_t < len(day.trd_ts) and int(day.trd_ts[i_t]) == ts0:
                items.append(_trade_msg(i_t))
                i_t += 1
        if what in ("all", "candles"):
            while i_c < len(day.ohl_ts) and int(day.ohl_ts[i_c]) + tf_ns == ts0:
                items.append(_candle_msg(i_c))
                i_c += 1

        if not items:
            # Shouldn't happen, but keep the stream moving.
            continue
        if len(items) == 1:
            yield emit(items[0])
        else:
            yield emit({"type": "batch", "ts_event": ts0 - shift_ns, "items": items})


async def _aiter_stream_multi(
    booktape: LoadedDay,
    ohlcv_by_tf: Dict[str, LoadedDay],
    start_ts_ns: int,
    speed: float,
    request: Request,
    include_booktrades: bool,
    max_idle_s: float = MAX_IDLE_SLEEP_S_DEFAULT,
    shift_ns: int = 0,
) -> Iterable[bytes]:
    """
    Single multiplexed SSE stream: book + trades + candles for MULTIPLE timeframes at once.

    Replaces the previous "one SSE per chart + one for book/tape" fan-out (N independent server
    iterations of the same day) with a single merged cursor. Candle items are tagged with their
    timeframe ("tf") so the client can route each one to the matching chart(s).
    """
    mbp_ts = booktape.mbp_ts
    trd_ts = booktape.trd_ts

    i_b = _bisect_left(mbp_ts, start_ts_ns) if include_booktrades else len(mbp_ts)
    i_t = _bisect_left(trd_ts, start_ts_ns) if (trd_ts and include_booktrades) else len(trd_ts)

    # Per-timeframe candle cursors. Each timeframe's bars are emitted at their own bucket CLOSE
    # (t + tf_ns) so no chart can reveal a completed bar before the replay clock passes through it.
    tfs = list(ohlcv_by_tf.keys())
    tf_ns_by_tf: Dict[str, int] = {tf: _TF_NS.get(tf, int(1e9)) for tf in tfs}
    i_c: Dict[str, int] = {}
    for tf in tfs:
        ohl_ts = ohlcv_by_tf[tf].ohl_ts
        i_c[tf] = _bisect_right(ohl_ts, int(start_ts_ns) - tf_ns_by_tf[tf]) if ohl_ts else 0

    prev_ts = start_ts_ns

    def emit(obj: Dict[str, Any]) -> bytes:
        return f"data: {json.dumps(obj, separators=(',',':'))}\n\n".encode("utf-8")

    def _book_msg(i: int) -> Dict[str, Any]:
        bids = [[_price_to_float(booktape.bid_px[i][j]), _size_to_int(booktape.bid_sz[i][j])] for j in range(10)]
        asks = [[_price_to_float(booktape.ask_px[i][j]), _size_to_int(booktape.ask_sz[i][j])] for j in range(10)]
        return {"type": "book", "ts_event": int(mbp_ts[i]) - shift_ns, "bids": bids, "asks": asks}

    def _trade_msg(i: int) -> Dict[str, Any]:
        return {
            "type": "trade",
            "ts_event": int(trd_ts[i]) - shift_ns,
            "price": _price_to_float(booktape.trd_px[i]),
            "size": int(booktape.trd_sz[i]),
        }

    def _candle_msg(tf: str, i: int) -> Dict[str, Any]:
        d = ohlcv_by_tf[tf]
        return {
            "type": "candle",
            "tf": tf,
            # See the note in _aiter_stream: ts_event is the bar CLOSE, the moment it is observable.
            "ts_event": int(d.ohl_ts[i]) + tf_ns_by_tf[tf] - shift_ns,
            "t": int(d.ohl_ts[i]) - shift_ns,
            "o": _price_to_float(d.ohl_o[i]),
            "h": _price_to_float(d.ohl_h[i]),
            "l": _price_to_float(d.ohl_l[i]),
            "c": _price_to_float(d.ohl_c[i]),
            "v": int(d.ohl_v[i]),
        }

    while True:
        if await request.is_disconnected():
            return

        next_ts: Optional[int] = None
        if i_b < len(mbp_ts):
            next_ts = mbp_ts[i_b]
        if i_t < len(trd_ts):
            ts = trd_ts[i_t]
            if next_ts is None or ts < next_ts:
                next_ts = ts
        for tf in tfs:
            ohl_ts = ohlcv_by_tf[tf].ohl_ts
            ci = i_c[tf]
            if ci < len(ohl_ts):
                ts = ohl_ts[ci] + tf_ns_by_tf[tf]
                if next_ts is None or ts < next_ts:
                    next_ts = ts

        if next_ts is None:
            yield emit({"type": "eos"})
            return

        dt_ns = max(0, int(next_ts) - int(prev_ts))
        prev_ts = int(next_ts)
        sleep_s = (dt_ns / 1e9) / max(0.0001, float(speed))
        if max_idle_s and max_idle_s > 0 and sleep_s > max_idle_s:
            sleep_s = float(max_idle_s)
        remaining = float(sleep_s)
        while remaining > 0:
            if await request.is_disconnected():
                return
            chunk = 0.25 if remaining > 0.25 else remaining
            await asyncio.sleep(chunk)
            remaining -= chunk

        items: List[Dict[str, Any]] = []
        ts0 = int(next_ts)
        # Deterministic tie ordering: book, then trade, then candles (by tf order).
        if include_booktrades:
            while i_b < len(mbp_ts) and int(mbp_ts[i_b]) == ts0:
                items.append(_book_msg(i_b))
                i_b += 1
            while i_t < len(trd_ts) and int(trd_ts[i_t]) == ts0:
                items.append(_trade_msg(i_t))
                i_t += 1
        for tf in tfs:
            ohl_ts = ohlcv_by_tf[tf].ohl_ts
            while i_c[tf] < len(ohl_ts) and int(ohl_ts[i_c[tf]]) + tf_ns_by_tf[tf] == ts0:
                items.append(_candle_msg(tf, i_c[tf]))
                i_c[tf] += 1

        if not items:
            continue
        if len(items) == 1:
            yield emit(items[0])
        else:
            yield emit({"type": "batch", "ts_event": ts0 - shift_ns, "items": items})


@APP.get("/api/stream")
async def stream(
    request: Request,
    symbol: str = Query(...),
    day: str = Query(...),
    ts: Optional[str] = Query(None, description="Datetime string interpreted in tz_name unless explicit offset/Z is provided."),
    ts_ns: Optional[int] = Query(None, description="UTC epoch ns. If provided, overrides ts."),
    speed: float = Query(1.0),
    tf: str = Query("1s"),
    tfs: Optional[str] = Query(
        None,
        description="Comma-separated timeframes to multiplex candles for in ONE stream (e.g. '1s,1m,5m'). When set, candle items are tagged with 'tf'.",
    ),
    what: str = Query("all", description="all | booktrades | candles"),
    max_idle: Optional[float] = Query(
        None,
        description="Clamp wall-clock seconds between events so dead gaps fast-forward. Defaults to server SIM_MAX_IDLE_S.",
    ),
    data_dir: str = Query(str(DATA_DIR_DEFAULT)),
    tz_name: str = Query(LOCAL_TZ_NAME_DEFAULT),
):
    # Validate the pacing knobs. `speed` reached asyncio.sleep() unchecked: NaN made every sleep
    # NaN (the stream stalled forever holding the loaded day in memory), and a negative value made
    # dt_ns/speed negative so the whole session was emitted in one burst with no pacing at all.
    if not (speed == speed) or speed <= 0:  # NaN-safe
        raise HTTPException(status_code=400, detail="speed must be a finite number > 0")
    if speed > MAX_STREAM_SPEED:
        raise HTTPException(status_code=400, detail=f"speed must be <= {MAX_STREAM_SPEED}")
    if max_idle is None:
        max_idle_s = MAX_IDLE_SLEEP_S_DEFAULT
    else:
        max_idle_s = float(max_idle)
        if not (max_idle_s == max_idle_s) or max_idle_s < 0:
            raise HTTPException(status_code=400, detail="max_idle must be a finite number >= 0")

    what = (what or "all").strip().lower()
    if what not in ("all", "booktrades", "candles"):
        raise HTTPException(status_code=400, detail="what must be one of: all, booktrades, candles")

    # Parse the (optional) multiplexed timeframe list.
    tf_list: List[str] = []
    if tfs:
        seen = set()
        for raw in str(tfs).split(","):
            t = raw.strip()
            if t and t in _TF_NS and t not in seen:
                seen.add(t)
                tf_list.append(t)
        if not tf_list:
            raise HTTPException(status_code=400, detail=f"tfs contained no known timeframe (allowed: {sorted(_TF_NS)})")

    symbol, day, data_path = _validate_request_params(symbol, day, data_dir)
    real_symbol, real_day, shift_ns = _resolve_replay_target(symbol, day)

    try:
        # Resolve the playhead timestamp against the base timeframe's OHLCV grid.
        # NOTE: run_in_threadpool -- a cold (symbol, day) is a multi-second, multi-gigabyte parquet
        # read. Doing it inline in this async endpoint blocked the whole event loop, freezing every
        # other request and every other client's in-flight stream.
        base_tf = tf_list[0] if tf_list else tf
        loaded = await run_in_threadpool(_load_day, real_symbol, real_day, data_path, tz_name, base_tf)
        if ts_ns is None:
            if ts is None:
                raise ValueError("Provide either ts or ts_ns")
            ts_ns = _parse_ts_et_to_ns(ts, tz_name)
        else:
            ts_ns = int(ts_ns)
        # A blind client's clock is shifted; translate its requested start to the real timeline.
        ts_ns += shift_ns
    except Exception as e:
        raise HTTPException(status_code=400, detail=_blind_safe_detail(e, shift_ns)) from e

    try:
        # Validate the requested time is within the data range, but DO NOT use the snapped-back
        # value as the stream cursor. _resolve_effective_ts() snaps to the latest OHLCV bucket
        # boundary of the base timeframe (e.g. down to the second for 1s, or down to the minute
        # for 1m). Using that as the start makes the replay REWIND by up to one bucket on every
        # resume: the server re-emits (and re-sleeps through) already-seen book/trade events while
        # the client's monotonic guards drop them, so the tape freezes, the book flickers backward,
        # the "Now" clock stalls, and the chart desyncs until the stream catches back up to the
        # true playhead. Start the stream at the EXACT requested playhead instead.
        _ts_eff, _ = _resolve_effective_ts(loaded, ts_ns)
    except Exception as e:
        raise HTTPException(status_code=400, detail=_blind_safe_detail(e, shift_ns)) from e

    start_ns = int(ts_ns)

    # Multiplexed mode: one stream carries book + trades + candles for every requested timeframe.
    if tf_list:
        ohlcv_by_tf: Dict[str, LoadedDay] = {}
        try:
            for t in tf_list:
                ohlcv_by_tf[t] = await run_in_threadpool(_load_day, real_symbol, real_day, data_path, tz_name, t)
        except Exception as e:
            raise HTTPException(status_code=400, detail=_blind_safe_detail(e, shift_ns)) from e
        include_bt = what in ("all", "booktrades")

        async def gen_multi() -> Iterable[bytes]:
            yield b"retry: 1000\n\n"
            async for chunk in _aiter_stream_multi(
                loaded,
                ohlcv_by_tf,
                start_ns,
                speed,
                request,
                include_booktrades=include_bt,
                max_idle_s=max_idle_s,
                shift_ns=shift_ns,
            ):
                yield chunk

        return StreamingResponse(
            gen_multi(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    async def gen() -> Iterable[bytes]:
        # If client disconnects, we stop yielding.
        yield b"retry: 1000\n\n"
        async for chunk in _aiter_stream(
            loaded, start_ns, speed, request, what=what, max_idle_s=max_idle_s, shift_ns=shift_ns
        ):
            yield chunk

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


if __name__ == "__main__":
    import uvicorn

    import os

    # Override with env vars if desired:
    #   HOST=127.0.0.1 PORT=8000 python Simulator/Simulator.py
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(APP, host=host, port=port, reload=False)

