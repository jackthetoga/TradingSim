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
import json
import time
import asyncio
import re
import threading
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

try:
    from zoneinfo import ZoneInfo
except Exception:  # pragma: no cover
    ZoneInfo = None  # type: ignore


APP = FastAPI()

# Config persistence (saved to disk)
PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIGS_DIR = PROJECT_ROOT / "Configs"
CONFIGS_ALLOWED = {
    "layout": "layout.json",
    "hotkeys": "hotkeys.json",
    "commands": "commands.json",
    "settings": "settings.json",
}

# Default data location (Databento parquet outputs)
DATA_DIR_DEFAULT = PROJECT_ROOT / "databento_out"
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
  <!-- TradingView Lightweight Charts (standalone build). -->
  <script src="https://unpkg.com/lightweight-charts/dist/lightweight-charts.standalone.production.js"></script>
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
    }
    body { margin: 0; background: var(--bg); color: var(--fg); font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, Arial, sans-serif; }
    .topbar { padding: 12px 14px; border-bottom: 1px solid var(--grid); display: flex; gap: 12px; align-items: center; flex-wrap: wrap; }
    .topbar input, .topbar select, .topbar button {
      background: #0f1723; border: 1px solid var(--grid); color: var(--fg); padding: 6px 8px; border-radius: 8px;
    }
    .topbar button { cursor: pointer; }
    .topbar button.primary { background: #14304f; border-color: #2f5a8a; }
    .topbar button.danger { background: #3a1820; border-color: #7f2a3a; }
    .topbar label { display: inline-flex; gap: 6px; align-items: center; color: var(--muted); font-size: 12px; }
    .topbar .spacer { flex: 1; }
    .error { color: #ff6b6b; font-size: 12px; }
    .hint { color: var(--muted); font-size: 12px; }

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
    #tapeList { height: 360px; overflow: auto; font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace; font-size: 14px; background: #000; }
    .tline { padding: 3px 8px; border-bottom: 1px solid rgba(34,48,69,0.35); display: grid; grid-template-columns: 140px 1fr 1fr; gap: 10px; background: #000; }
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
  <div class="topbar">
    <label>Symbol <input id="symbol" value="MNTS" size="6"/></label>
    <label>Day <input id="day" value="2026-01-05" size="10"/></label>
    <label>Time (ET) <input id="ts" value="2026-01-05 09:30:00" size="24"/></label>
    <label>Session
      <select id="catalog">
        <option value="">(scan sessions)</option>
      </select>
    </label>
    <label>Speed
      <select id="speed">
        <option value="0.5">0.5x</option>
        <option value="1" selected>1x</option>
        <option value="2">2x</option>
      </select>
    </label>
    <button id="load" class="primary">Load</button>
    <button id="play" class="primary">Play</button>
    <button id="pause" class="danger">Pause</button>
    <div class="spacer"></div>
    <div id="now" class="hint"></div>
    <div id="status" class="hint"></div>
    <div id="err" class="error"></div>
  </div>

  <div id="workspace"></div>

<script>
// Disk-backed configs (injected by backend). If null, we fall back to localStorage/defaults.
const DISK_LAYOUT = __DISK_LAYOUT__;
const DISK_HOTKEYS = __DISK_HOTKEYS__;
const DISK_COMMANDS = __DISK_COMMANDS__;
const DISK_SETTINGS = __DISK_SETTINGS__;

// ---------------- Windowing (drag/resize/popout) ----------------

// URL params
const QS = new URLSearchParams(location.search);
const POPOUT = QS.get('popout'); // l2 | tape | news | chart-<id> (any window id)

function $(id){ return document.getElementById(id); }

// ---------------- Session catalog dropdown ----------------
let catalogMap = new Map();
async function initCatalogDropdown(){
  const sel = $('catalog');
  if (!sel) return;
  sel.disabled = true;
  sel.innerHTML = `<option value="">(scan sessions)</option>`;
  catalogMap = new Map();
  try {
    const resp = await fetch(`/api/catalog`);
    const data = await resp.json();
    if (!resp.ok){
      const detail = data?.detail || 'Failed to load catalog';
      sel.innerHTML = `<option value="">(catalog error)</option>`;
      setErr(String(detail));
      sel.disabled = false;
      return;
    }
    const items = Array.isArray(data?.items) ? data.items : [];
    sel.innerHTML = `<option value="">Sessions…</option>`;
    for (const it of items){
      const sym = String(it.symbol || '').trim();
      const day = String(it.day || '').trim();
      const ts = String(it.start_et || '').trim();
      const label = String(it.label || '').trim() || `${sym} ${day}`;
      const id = `${sym}__${day}__${Number(it.start_ts_ns ?? 0)}`;
      catalogMap.set(id, {symbol: sym, day, ts, label});
      const opt = document.createElement('option');
      opt.value = id;
      opt.textContent = label;
      sel.appendChild(opt);
    }
    sel.disabled = false;
  } catch (e) {
    sel.innerHTML = `<option value="">(catalog error)</option>`;
    sel.disabled = false;
    setErr(`Catalog error: ${e?.message ?? e}`);
  }

  sel.addEventListener('change', async ()=>{
    const id = sel.value;
    if (!id) return;
    const it = catalogMap.get(id);
    if (!it) return;
    try {
      $('symbol').value = it.symbol;
      $('day').value = it.day;
      $('ts').value = it.ts;
      await doLoad(true);
    } catch (e) {
      setErr(`Failed to load session: ${e?.message ?? e}`);
    }
  });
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
      try { ch?.tv?.remove?.(); } catch {}
      try { ch?.macdTv?.remove?.(); } catch {}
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
  win.innerHTML = `
    <div class="wtitle">
      <div class="wlabel">${title}</div>
      <div class="wbtns">
        <button class="wbtn" data-act="pop">Pop out</button>
        <button class="wbtn" data-act="close">×</button>
      </div>
    </div>
    <div class="wbody">${bodyHtml}</div>
    <div class="wdragEdge wdragEdgeL" data-drag="edge"></div>
    <div class="wdragEdge wdragEdgeR" data-drag="edge"></div>
    <div class="wresizer"></div>
  `;
  ws.appendChild(win);
  function clampWinToWorkspace(){
    try {
      const wsW = ws?.clientWidth ?? 0;
      const wsH = ws?.clientHeight ?? 0;
      if (!Number.isFinite(wsW) || !Number.isFinite(wsH) || wsW <= 0 || wsH <= 0) return;
      const winW = parseInt(win.style.width, 10) || win.offsetWidth || 0;
      // Keep at least part of the window accessible so it can't be "lost". A window may hang off
      // either side horizontally, but never above the top, where the title bar would be
      // unreachable -- hence the asymmetry between minX and minY.
      const minVisibleX = 80;   // px of window that must remain visible horizontally
      const minVisibleY = 34;   // px (title bar) that must remain visible vertically
      let x = parseInt(win.style.left, 10) || 0;
      let y = parseInt(win.style.top, 10) || 0;
      const minX = -(Math.max(0, winW - minVisibleX));
      const maxX = wsW - minVisibleX;
      const minY = 0;
      const maxY = wsH - minVisibleY;
      x = Math.min(maxX, Math.max(minX, x));
      y = Math.min(maxY, Math.max(minY, y));
      win.style.left = `${x}px`;
      win.style.top = `${y}px`;
    } catch {}
  }
  // drag
  const bar = win.querySelector('.wtitle');
  let dragging=false, sx=0, sy=0, ox=0, oy=0, dragPid=null;
  const startDrag = (e)=>{
    if (e.target && e.target.closest('.wbtns')) return;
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

// Add CSS for windowing
const style = document.createElement('style');
style.textContent = `
  #workspace { position: relative; height: calc(100vh - 58px); overflow: hidden; }
  .win { position: absolute; background: var(--panel); border: 1px solid var(--grid); border-radius: 12px; overflow: hidden; box-shadow: 0 10px 30px rgba(0,0,0,0.35); }
  .wtitle { height: 34px; display: flex; align-items: center; justify-content: space-between; padding: 0 10px; background: rgba(15,23,35,0.85); border-bottom: 1px solid var(--grid); cursor: grab; user-select: none; }
  .wlabel { color: var(--muted); font-size: 12px; font-weight: 700; }
  .wbtns { display: flex; gap: 6px; }
  .wbtn { padding: 4px 8px; border-radius: 8px; background: #0f1723; border: 1px solid var(--grid); color: var(--fg); font-size: 12px; cursor: pointer; }
  .wbody { height: calc(100% - 34px); padding: 10px 12px; overflow: auto; }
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
  .cmdWrap { display:grid; grid-template-columns: 280px 1fr; gap: 10px; height: 100%; min-height: 0; }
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
    flex: 0 0 220px; height: 220px; min-height: 220px; width: 100%; resize: vertical;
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
  for (const k of ['commissionPerShare','minCommission','secFeeRate','tafPerShare','tafMaxPerOrder']){
    const v = Number(obj[k]);
    if (Number.isFinite(v) && v >= 0) out[k] = v;
  }
  return out;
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
let _replayFlushRaf = null;
let _replayFlushTimer = null;
const MAX_TAPE_RENDER_PER_FRAME = 120; // render cap; prevents DOM blowups during intense bursts
const MAX_EVENTS_PROCESS_PER_FRAME = 2000; // processing cap; prevents long JS tasks during bursts
// Hard ceiling on the queue. requestAnimationFrame does not fire in a background tab while the SSE
// stream keeps delivering, so without a cap the queue grew without bound and, on refocus, replayed
// a multi-minute backlog against stale state.
const MAX_PENDING_EVENTS = 20000;
let _droppedEvents = 0;

function _enqueueReplayEvent(kind, m){
  if (_pendingEvents.length >= MAX_PENDING_EVENTS) {
    // Drop the oldest: the newest state is what matters for a UI that has fallen behind.
    _pendingEvents.shift();
    _droppedEvents++;
    if (_droppedEvents % 1000 === 1) {
      try { setStatus(`Falling behind: dropped ${_droppedEvents} events (tab backgrounded or speed too high)`); } catch {}
    }
  }
  _pendingEvents.push({k: kind, m});
  const ts = Number(m?.ts_event);
  if (Number.isFinite(ts)) _pendingMaxTs = (_pendingMaxTs == null) ? ts : Math.max(Number(_pendingMaxTs), ts);
  _scheduleReplayFlush();
}

function _scheduleReplayFlush(){
  if (_replayFlushRaf != null || _replayFlushTimer != null) return;
  // In a hidden tab rAF never fires; fall back to a timer so the queue keeps draining.
  if (typeof document !== 'undefined' && document.hidden) {
    _replayFlushTimer = setTimeout(()=>{ _replayFlushTimer = null; _flushReplay(); }, 100);
    return;
  }
  _replayFlushRaf = requestAnimationFrame(()=>{ _replayFlushRaf = null; _flushReplay(); });
}

function _flushReplay(){
  const events = _pendingEvents;
  const maxTs = _pendingMaxTs;
  _pendingEvents = [];
  _pendingMaxTs = null;

  let remainder = [];
  let proc = events;
  if (events.length > MAX_EVENTS_PROCESS_PER_FRAME) {
    proc = events.slice(0, MAX_EVENTS_PROCESS_PER_FRAME);
    remainder = events.slice(MAX_EVENTS_PROCESS_PER_FRAME);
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
let _tradingRenderRaf = null;
function _scheduleTradingRender(){
  if (_tradingRenderRaf != null) return;
  _tradingRenderRaf = requestAnimationFrame(()=>{
    _tradingRenderRaf = null;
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
      setNow(`Now: ${nsToEt(playheadNs)} ET`);
    }
    // Allow buffered candle updates (e.g., higher TF) to become visible only once complete.
    for (const ch of charts?.values?.() ?? []) {
      flushPendingCandles(ch);
    }
    // Reveal any breaking-news headlines whose wire time we've now reached.
    try { revealNews(playheadNs); } catch {}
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
    if (!newsItems.length) {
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

function setErr(msg){ $('err').textContent = msg || ''; }
function setStatus(msg){ $('status').textContent = msg || ''; }
function setNow(msg){ $('now').textContent = msg || ''; }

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

function appendTape(tr){
  const tape = $('tapeList');
  if (!tape) return;
  const line = document.createElement('div');
  const cls = classifyTrade(tr.price);
  line.className = 'tline ' + (cls === 'ask' ? 't-ask' : cls === 'bid' ? 't-bid' : 't-mid');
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
    const line = document.createElement('div');
    const cls = classifyTrade(tr.price);
    line.className = 'tline ' + (cls === 'ask' ? 't-ask' : cls === 'bid' ? 't-bid' : 't-mid');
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

function _tvCandleFromInternal(c){
  // Lightweight Charts expects {time: unixSeconds, open, high, low, close}
  const time = _tvSecFromNs(c.t);
  const open = Number(c.o), high = Number(c.h), low = Number(c.l), close = Number(c.c);
  if (!Number.isFinite(time) || !Number.isFinite(open) || !Number.isFinite(high) || !Number.isFinite(low) || !Number.isFinite(close)) return null;
  return { time, open, high, low, close };
}

function _tvVolFromInternal(c){
  const up = Number(c.c) >= Number(c.o);
  const time = _tvSecFromNs(c.t);
  if (!Number.isFinite(time)) return null;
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

function tvSetData(chart){
  if (!chart?.candleSeries) return;
  const candles = (chart.candles || []).filter(c=>c && Number.isFinite(c.t));
  const data = candles.map(_tvCandleFromInternal).filter(x=>x);
  const vols = candles.map(_tvVolFromInternal).filter(x=>x);
  const ts = chart.tv?.timeScale?.();
  const prevRange = ts?.getVisibleLogicalRange?.() || null;
  const prevLen = (chart._lastSetDataLen != null) ? Number(chart._lastSetDataLen) : null;
  try {
    console.debug(`[tv] setData ${chart.id} tf=${chart.tf} candles=${data.length} vols=${vols.length}`);
    chart.candleSeries.setData(data);
    if (chart.volSeries) chart.volSeries.setData(vols);
    chart._lastSetDataLen = data.length;
    // IMPORTANT: do NOT fitContent() on every setData. That "zooms out" the chart periodically
    // (especially on higher TF when completed candles are applied). Only auto-fit on initial load
    // or explicit snapshot reload.
    if (chart._fitNext) {
      chart._fitNext = false;
      try { ts?.fitContent?.(); } catch {}
    } else if (prevRange && ts?.setVisibleLogicalRange) {
      try {
        // If we prepended history (len grew), shift the logical range so the user stays on the same bars.
        if (prevLen != null && Number.isFinite(prevLen) && data.length > prevLen) {
          const delta = data.length - prevLen;
          ts.setVisibleLogicalRange({ from: prevRange.from + delta, to: prevRange.to + delta });
        } else {
          ts.setVisibleLogicalRange(prevRange);
        }
      } catch {}
    }
    if (chart.hudEl) chart.hudEl.textContent = `Bars: ${data.length}`;
    chart._indDirty = true;
  } catch (e) {
    const msg = `Chart setData failed (tf=${chart.tf}): ${e?.message ?? e}`;
    console.error(msg, e);
    setErr(msg);
  }
}

function tvUpdateLast(chart){
  if (!chart?.candleSeries) return;
  const n = chart.candles?.length || 0;
  if (n === 0) return;
  const last = chart.candles[n-1];
  const c = _tvCandleFromInternal(last);
  const v = _tvVolFromInternal(last);
  try {
    if (c) chart.candleSeries.update(c);
    if (v && chart.volSeries) chart.volSeries.update(v);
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
  const candles = (chart.candles || []).filter(c=>c && Number.isFinite(c.t));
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
  if (chart._raf) return;
  chart._raf = requestAnimationFrame(()=>{
    chart._raf = 0;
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
  chart.liveBucket = bucket;
  const last = chart.candles.length ? chart.candles[chart.candles.length-1] : null;
  const vAdd = Number(size || 0);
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

        <div class="lbl">Display</div>
        <input id="entry-display" class="num" type="number" min="0" step="1" value="0" title="0 = show full size"/>
      </div>

      <div class="entryBtns">
        <button id="entry-send-buy" class="entryBtn entryBuy">BUY</button>
        <button id="entry-send-sell" class="entryBtn entrySell">SELL</button>
      </div>

      <div class="entryHint">
        Local fill sim (MKT/LMT/STOP/STOP-LMT). Price helpers use current Book/Tape.
      </div>
    </div>
  `;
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

    if (!symbol) { setErr('Entry: missing symbol'); return; }
    if (!Number.isFinite(shares) || shares <= 0) { setErr('Entry: invalid share size'); return; }
    if ((ordType === 'LMT' || ordType === 'STOPLMT') && (!Number.isFinite(lmt) || lmt == null)) { setErr('Entry: limit price required'); return; }
    if ((ordType === 'STOP' || ordType === 'STOPLMT') && (!Number.isFinite(stop) || stop == null)) { setErr('Entry: stop trigger required'); return; }
    if (ordType !== 'MKT' && ordType !== 'LMT' && ordType !== 'STOP' && ordType !== 'STOPLMT') { setErr('Entry: invalid order type'); return; }

    setErr('');
    placeOrder({
      symbol,
      side,
      type: ordType,
      qty: Math.floor(shares),
      limitPx: (ordType === 'LMT' || ordType === 'STOPLMT') ? Number(lmt) : null,
      stopPx: (ordType === 'STOP' || ordType === 'STOPLMT') ? Number(stop) : null,
      route: route || null,
      display,
    });
  };

  buyBtn?.addEventListener('click', (e)=>{ e.preventDefault(); send('BUY'); });
  sellBtn?.addEventListener('click', (e)=>{ e.preventDefault(); send('SELL'); });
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
    wins[id] = {
      x: _numPx(w.style.left, 0),
      y: _numPx(w.style.top, 0),
      w: _numPx(w.style.width, 420),
      h: _numPx(w.style.height, 300),
      z: _numPx(w.style.zIndex, 0),
      hidden: (w.style.display === 'none'),
    };
  });
  const chartLayouts = [];
  try {
    for (const ch of charts.values()){
      const w = ch?.win;
      if (!w) continue;
      if (w?.dataset?.closed === '1') continue;
      chartLayouts.push({
        id: ch.id,
        tf: ch.tf,
        x: _numPx(w.style.left, 0),
        y: _numPx(w.style.top, 0),
        w: _numPx(w.style.width, 820),
        h: _numPx(w.style.height, 680),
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

const BASE_COMMANDS = [
  { id: 'trade.buy', label: 'Buy (uses Order Entry settings)', contexts: ['global','entry'] },
  { id: 'trade.sell', label: 'Sell (uses Order Entry settings)', contexts: ['global','entry'] },
  { id: 'risk.flatten_all', label: 'Close all positions (flatten)', contexts: ['global'] },
  { id: 'risk.cancel_all_orders', label: 'Close all open orders (cancel all)', contexts: ['global'] },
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
  const out = { version: 2, bindings: _clone(HK_DEFAULTS), customCommands: {} };
  if (!obj || typeof obj !== 'object') return out;
  if (obj.bindings && typeof obj.bindings === 'object') {
    out.bindings = _clone(obj.bindings);
    if (obj.customCommands && typeof obj.customCommands === 'object') out.customCommands = _clone(obj.customCommands);
    return out;
  }
  // v1
  out.bindings = _clone(obj);
  return out;
}

function exportHotkeysState(){
  return { version: 2, bindings: _clone(hk || HK_DEFAULTS), customCommands: _clone(hkCustom || {}) };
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
  return out;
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
          Use the <code>Commands</code> window to create DAS scripts, then bind them here (command id <code>das:&lt;id&gt;</code>).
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
    ? `<span class="hkWarn">Warnings:</span> ` + ws.slice(0,6).map(x=>`[${x.ctx}] ${x.chord} → ${x.cmd} (${x.kind})`).join('  ')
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
    rows.push(`
      <tr>
        <td><div style="font-weight:900;">${_escHtml(c.label)}</div><div class="entryHint">${_escHtml(c.id)}</div></td>
        <td>${binding ? `<span class="hkBadge">${_escHtml(binding)}</span>` : `<span class="entryHint">(unbound)</span>`}</td>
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
            <div class="setHint">
              Layout auto-saves to <code>Configs/layout.json</code>. “Save As…” writes an additional JSON file under <code>Configs/</code>.
            </div>
          </div>
        </div>
        <div class="setPane" id="set-pane-about" style="display:none;">
          <div class="setSection">
            <div style="color:var(--muted); font-size:12px; font-weight:900;">About</div>
            <div style="height:8px;"></div>
            <div class="setHint">Trading simulator settings. (More tabs can be added here over time.)</div>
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
          if (_wouldGoShort(o.symbol, 'SELL', rem)) { cancelOrder(o.id); cancelled += 1; }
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
  } catch {}
  document.getElementById('layoutSaveAs')?.addEventListener('click', async (e)=>{
    e.preventDefault();
    try {
      await saveConfigAs('layout', captureLayout(), 'layout.custom.json');
    } catch (err) {
      setErr(String(err?.message ?? err));
    }
  });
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
        <div class="entryHint">
          Bind via Hotkeys using command id: <span class="badge">das:&lt;id&gt;</span>
        </div>
      </div>
      <div class="cmdRight">
        <div class="cmdRow">
          <label class="hint" style="display:flex; gap:6px; align-items:center;">
            Name <input id="cmdName" placeholder="My DAS Command" style="width:260px;"/>
          </label>
          <span class="badge" id="cmdId">(no selection)</span>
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
    rows.push(`<div class="cmdItem ${on?'on':''}" data-id="${_escHtml(id)}">
      <div class="cmdName">${_escHtml(name)}</div>
      <div class="cmdSub">das:${_escHtml(id)}</div>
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
  if (nameEl) nameEl.value = String(c.name||'');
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

    const cell = (k)=>{
      // The symbol comes from a free-text input, so it must be escaped before reaching innerHTML.
      if (k === 'ticker') return _escHtml(symbol);
      if (k === 'shares') return String(sh);
      if (k === 'cost') return (cost == null || !Number.isFinite(cost)) ? '' : cost.toFixed(4);
      if (k === 'last') return (lastPx == null || !Number.isFinite(lastPx)) ? '' : lastPx.toFixed(4);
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
  for (const f of fills){
    const t = f.ts_ns ? nsToEt(f.ts_ns) : '';
    const cls = (f.realized != null && Number.isFinite(f.realized)) ? (f.realized >= 0 ? 'posUp' : 'posDn') : '';
    const rp = (f.realized != null && Number.isFinite(f.realized)) ? `<span class="${cls}">${Number(f.realized).toFixed(2)}</span>` : '';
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
  _scheduleTradingRender();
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
        setStatus(`Rejected ${o.id}: ${chk.reason || 'buying power exceeded'}`);
        continue;
      }
    }

    // Enforce no-shorting at trigger time too (positions could have changed since placement).
    if (!_allowShorting() && side === 'SELL') {
      const rem = _orderRemaining(o);
      if (_wouldGoShort(o.symbol, 'SELL', rem, { excludeOrderId: o.id })) {
        o.status = 'rejected';
        orders.set(o.id, o);
        renderOpenOrders();
        setStatus(`Rejected ${o.id}: shorting disabled`);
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

  if (s === 'BUY') {
    const chk = _wouldExceedBuyingPowerOnBuy({ symbol: sym, qty: q, type: t, limitPx: lim, stopPx: stp });
    if (!chk.ok) { setErr(`Order: ${chk.reason || 'buying power exceeded'}`); return null; }
  }

  if (!_allowShorting() && s === 'SELL') {
    if (_wouldGoShort(sym, 'SELL', q)) { setErr('Order: shorting disabled'); return null; }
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
        <button class="wbtn indGear" title="Indicator settings" style="padding:4px 8px;">⚙</button>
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
    // lightweight redraw throttle
    _raf: 0,
    liveBucket: null, // current in-progress TF bucket (all timeframes)
    pendingCandles: new Map(), // t -> candle (buffered until complete so we don't leak future OHLC)
    loadingMore: false,
    canLoadMore: true,
    _tvNeedsSetData: true,
    // Zoom/scroll behavior:
    // - We only auto-fit on initial snapshot load (otherwise setData causes periodic zoom-outs).
    _fitNext: true,
    // Used to preserve the user's view when we prepend history (loadMoreHistory).
    _lastSetDataLen: null,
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
  const data = await resp.json();
  if (myToken !== _snapshotLoadToken) return null; // superseded by a newer load
  if (!resp.ok){
    const detail = data?.detail || 'Failed to load snapshot';
    setErr(detail);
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
  setNow(playheadNs ? `Now: ${nsToEt(playheadNs)} ET` : '');
  resetTapeMonotonic(playheadNs);
  // If user "rewound" by loading an earlier snapshot, prune trading state to match.
  try { resetTradingToTime(playheadNs); } catch {}
  // Revealed headlines must be pruned too. They were only ever appended, so after a rewind the
  // 3pm halt headline stayed on screen while the tape replayed the morning.
  try { resetNewsToTime(playheadNs); } catch {}
  // Ensure trading UI reflects the reset state (renderL2 no longer triggers these).
  try { renderPositions(); } catch {}
  try { renderOpenOrders(); } catch {}
  try { renderHistory(); } catch {}
  // update all charts
  for (const ch of charts.values()){
    await loadChartSnapshot(ch);
  }
  // Seed higher-TF live candles using snapshot trades so initial H/L/C reflect "so far" (not future).
  for (const tr of (data.trades || [])) {
    for (const ch of charts.values()) {
      updateChartFromTrade(ch, Number(tr.ts_event), Number(tr.price), Number(tr.size));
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
  if (_replayFlushRaf != null){ try { cancelAnimationFrame(_replayFlushRaf); } catch {} _replayFlushRaf = null; }
  if (_replayFlushTimer != null){ try { clearTimeout(_replayFlushTimer); } catch {} _replayFlushTimer = null; }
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

async function loadChartSnapshot(chart){
  const symbol = $('symbol').value.trim();
  const day = $('day').value.trim();
  const tsNs = (playheadNs != null) ? playheadNs : loadedStartNs;
  if (tsNs == null) return;
  const barsByTf = { '1s': 900, '10s': 1200, '1m': 1200, '5m': 1200 };
  const bars = barsByTf[chart.tf] || 900;
  const resp = await fetch(`/api/candles_window?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&tf=${encodeURIComponent(chart.tf)}&end_ts_ns=${encodeURIComponent(tsNs)}&bars=${encodeURIComponent(bars)}`);
  const data = await resp.json();
  if (!resp.ok){
    const detail = data?.detail || 'Failed to load chart';
    setErr(detail);
    // Fallback chart TF to 1s if higher-TF candles are unavailable (missing or empty parquet).
    const d = String(detail).toLowerCase();
    if (chart.tf !== '1s' && (
      d.includes('missing parquet') ||
      d.includes('no ohlcv') ||
      d.includes('ohlcv parquet is empty') ||
      d.includes('0 rows matched') ||
      d.includes('selected time does not exist in data range')
    )){
      chart.tf = '1s';
      chart.win.querySelector('.wlabel').textContent = `Chart (1s)`;
      return await loadChartSnapshot(chart);
    }
    return;
  }
  chart.pendingCandles?.clear?.();
  chart.canLoadMore = true;
  chart._fitNext = true;
  chart._lastSetDataLen = null;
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
    const initPx = Number(lastTrade?.price ?? chart.candles[chart.candles.length-1]?.c ?? openPx);
    const o = Number.isFinite(openPx) ? openPx : (Number.isFinite(initPx) ? initPx : 0);
    const p = Number.isFinite(initPx) ? initPx : o;
    chart.candles.push({t: liveBucket, o, h: p, l: p, c: p, v: 0});
    // Seed the live candle using the last snapshot trades (best-effort).
    // This updates close/high/low/vol up to the most recent seen trades.
    // Note: trades list is limited; remaining intra-bar will update during playback.
    // (We only use this on load; during playback updateChartFromTrade is authoritative.)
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
  if (shouldBroadcast) {
    _broadcast({cmd:'load', symbol:$('symbol').value.trim(), day:$('day').value.trim(), ts:$('ts').value.trim(), speed:$('speed').value, playheadNs});
  }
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
    $('pause').textContent = 'Pause';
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
  $('pause').textContent = 'Pause';
  if (shouldBroadcast) {
    _broadcast({cmd:'play', symbol:$('symbol').value.trim(), day:$('day').value.trim(), ts:$('ts').value.trim(), speed:$('speed').value, playheadNs:start});
  }
}

function doPause(shouldBroadcast=true){
  setStatus('Paused');
  stopStream();
  isPaused = true;
  $('pause').textContent = 'Resume';
  if (shouldBroadcast) {
    _broadcast({cmd:'pause', symbol:$('symbol').value.trim(), day:$('day').value.trim(), speed:$('speed').value, playheadNs});
  }
}

$('load').addEventListener('click', ()=>doLoad(true));

// Play always plays (kept for convenience)
$('play').addEventListener('click', ()=>doPlay(true));

// Pause button is a toggle: Pause <-> Resume
$('pause').addEventListener('click', ()=>{
  if (isPaused) doPlay(true);
  else doPause(true);
});

// Changing speed mid-session had no effect: speed was only read when a stream started, so the
// replay kept running at the old rate while the selector showed the new one.
$('speed').addEventListener('change', ()=>{
  if (!isPaused) restartUnifiedStream();
  _broadcast({cmd:'speed', speed:$('speed').value, playheadNs});
});

// Build initial windows
const ws = $('workspace');
ws.style.height = `calc(100vh - ${document.querySelector('.topbar').getBoundingClientRect().height}px)`;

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
    <div id="tapeList"></div>
  `
});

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

// Primary chart TF selector in topbar now drives "add chart"
const addBtn = document.createElement('button');
addBtn.textContent = 'Add Chart';
addBtn.className = 'primary';
addBtn.style.marginLeft = '6px';
document.querySelector('.topbar').insertBefore(addBtn, document.querySelector('.spacer'));
addBtn.addEventListener('click', ()=>{
  const ch = createChartWindow('1s');
  tvResize(ch);
  if (loadedStartNs != null) loadChartSnapshot(ch);
});

// Window picker (spawn copies via popout; charts can be spawned in-workspace)
function spawnWindowInPage(id){
  const w = document.getElementById(id);
  if (!w) return;
  try { if (w.dataset?.closed === '1') delete w.dataset.closed; } catch {}
  w.style.display = 'block';
  // nudge so repeated spawns are visible
  const x = _numPx(w.style.left, 10);
  const y = _numPx(w.style.top, 10);
  w.style.left = `${x + 12}px`;
  w.style.top = `${y + 12}px`;
  try { bringToFront(w); } catch {}
  try { scheduleLayoutSave(); } catch {}
}

const winBtn = document.createElement('button');
winBtn.textContent = 'Windows';
winBtn.className = 'primary';
winBtn.style.marginLeft = '6px';
document.querySelector('.topbar').insertBefore(winBtn, document.querySelector('.spacer'));

// Quick access: Settings button (shows the Settings window)
const settingsBtn = document.createElement('button');
settingsBtn.textContent = 'Settings';
settingsBtn.className = 'primary';
settingsBtn.style.marginLeft = '6px';
document.querySelector('.topbar').insertBefore(settingsBtn, document.querySelector('.spacer'));
settingsBtn.addEventListener('click', (e)=>{
  e.preventDefault();
  try { spawnWindowInPage('settings'); } catch {}
});

const winPanel = document.createElement('div');
winPanel.style.position = 'fixed';
winPanel.style.right = '14px';
winPanel.style.top = '58px';
winPanel.style.zIndex = '9999';
winPanel.style.display = 'none';
winPanel.style.width = '320px';
winPanel.style.padding = '10px';
winPanel.style.border = '1px solid var(--grid)';
winPanel.style.borderRadius = '12px';
winPanel.style.background = 'rgba(15,23,35,0.97)';
winPanel.style.boxShadow = '0 10px 30px rgba(0,0,0,0.45)';
winPanel.innerHTML = `
  <div style="display:flex; justify-content:space-between; align-items:center; gap:10px;">
    <div style="color:var(--muted); font-weight:800; font-size:12px;">Window Picker</div>
    <button class="wbtn" id="wp-close" style="padding:4px 8px;">Close</button>
  </div>
  <div style="height:10px;"></div>
  <div style="color:var(--muted); font-weight:800; font-size:12px;">Spawn window</div>
  <div style="display:flex; flex-wrap:wrap; gap:8px; margin-top:8px;">
    <button class="wbtn" data-win="l2">LVL2</button>
    <button class="wbtn" data-win="tape">Tape</button>
    <button class="wbtn" data-win="entry">Order Entry</button>
    <button class="wbtn" data-win="commands">Commands</button>
    <button class="wbtn" data-win="positions">Positions</button>
    <button class="wbtn" data-win="history">History</button>
    <button class="wbtn" data-win="orders">Open Orders</button>
    <button class="wbtn" data-win="news">News</button>
    <button class="wbtn" data-win="settings">Settings</button>
  </div>
  <div style="height:12px;"></div>
  <div style="color:var(--muted); font-weight:800; font-size:12px;">Spawn chart</div>
  <div style="display:flex; flex-wrap:wrap; gap:8px; margin-top:8px;">
    <button class="wbtn" data-chart="1s">Chart 1s</button>
    <button class="wbtn" data-chart="10s">Chart 10s</button>
    <button class="wbtn" data-chart="1m">Chart 1m</button>
    <button class="wbtn" data-chart="5m">Chart 5m</button>
  </div>
  <div style="height:10px;"></div>
  <div class="entryHint">Spawn shows the window in the current page. Charts can be spawned repeatedly.</div>
`;
document.body.appendChild(winPanel);

function _closeWinPanel(){ winPanel.style.display = 'none'; }
winBtn.addEventListener('click', ()=>{
  winPanel.style.display = (winPanel.style.display === 'none') ? 'block' : 'none';
});
winPanel.querySelector('#wp-close')?.addEventListener('click', (e)=>{ e.preventDefault(); _closeWinPanel(); });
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
if (_chartLayouts.length) {
  // remove any existing charts created earlier (none by default currently)
  for (const c of _chartLayouts){
    const tf = c?.tf || '1s';
    const ch = createChartWindow(tf);
    _placeWin(ch.win, Number(c.x ?? 12), Number(c.y ?? 548), Number(c.w ?? 460), Number(c.h ?? 520));
    tvResize(ch);
  }
} else {
  // Default charts: 5m, 1m, 10s (arranged left-to-right beneath L2 + Tape)
  const ch5m = createChartWindow('5m');
  _placeWin(ch5m.win, 12, 548, 460, 520);
  tvResize(ch5m);

  const ch1m = createChartWindow('1m');
  _placeWin(ch1m.win, 484, 548, 460, 520);
  tvResize(ch1m);

  const ch10s = createChartWindow('10s');
  _placeWin(ch10s.win, 956, 548, 460, 520);
  tvResize(ch10s);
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
loadSnapshot();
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
    mbp_path = data_dir / f"XNAS.ITCH.{day}.mbp-10.parquet"
    trd_path = data_dir / f"EQUS.MINI.{day}.trades.parquet"
    if not mbp_path.exists():
        raise FileNotFoundError(f"Missing parquet: {mbp_path}")
    if not trd_path.exists():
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

    trd_cols = ["ts_event", "symbol", "price", "size"]
    trd = _read_parquet_cols(trd_path, trd_cols, filters=[("symbol", "=", symbol)])
    trd_ts = [_ts_to_ns(x) for x in trd["ts_event"]]
    trd_px = [x for x in trd["price"]]
    trd_sz = [int(x) for x in trd["size"]]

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
    ohl_path = data_dir / f"EQUS.MINI.{day}.ohlcv-{tf}.parquet"
    if not ohl_path.exists():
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
    bids = [[_price_to_float(day.bid_px[i][j]), int(day.bid_sz[i][j])] for j in range(10)]
    asks = [[_price_to_float(day.ask_px[i][j]), int(day.ask_sz[i][j])] for j in range(10)]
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
    return HTMLResponse(html)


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
    try:
        loaded = _load_day(symbol, day, data_path, tz_name, tf=tf)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    lo, hi = loaded.bounds()
    return JSONResponse(
        {
            "symbol": symbol,
            "day": day,
            "tz_name": tz_name,
            "data_dir": str(data_path),
            "tf": loaded.tf,
            "start_ns": lo,
            "end_ns": hi,
            # Only the count, not the array: this used to serialize every bar timestamp for the day
            # (~23k values at 1s), a multi-megabyte response for a "metadata" endpoint.
            "ohlcv_bar_count": len(loaded.ohl_ts),
        }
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
    try:
        items = _load_news(symbol, day, data_path)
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
    try:
        loaded = _load_day(symbol, day, data_path, tz_name, tf=tf)
        if ts_ns is None:
            if ts is None:
                raise ValueError("Provide either ts or ts_ns")
            ts_ns = _parse_ts_et_to_ns(ts, tz_name)
        else:
            ts_ns = int(ts_ns)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    try:
        # Range validation only. The snapped bucket start is NOT used as the playhead: snapping it
        # rewound the clock by up to a full timeframe (five minutes on a 5m chart) while the book and
        # tape stayed at the requested time, so the three panes disagreed about "now". /api/stream
        # already starts at the exact requested time; the snapshot now matches it.
        _snapped, warn = _resolve_effective_ts(loaded, ts_ns)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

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
        {
            "ts_requested": int(ts_ns),
            "ts_effective": playhead_ns,
            "book": book,
            "trades": trades,
            "candles": candles,
            "book_ts": int(ts_book) if ts_book is not None else None,
            "tf": loaded.tf,
            "warning": warn,
        }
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
    try:
        loaded = _load_day(symbol, day, data_path, tz_name, tf=tf)
        end_ts_ns = int(end_ts_ns)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    try:
        # Range validation only; see the note in /api/snapshot about not snapping the playhead.
        _snapped, warn = _resolve_effective_ts(loaded, end_ts_ns)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    tf_ns = _TF_NS.get(loaded.tf, int(1e9))
    end_ns = int(end_ts_ns)
    start_ns = max(loaded.ohl_ts[0] if loaded.ohl_ts else end_ns, end_ns - int(bars) * tf_ns)
    candles = _candles_window(loaded, start_ns, end_ns)
    return JSONResponse(
        {
            "tf": loaded.tf,
            "end_effective": end_ns,
            "warning": warn,
            "candles": candles,
        }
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
    requested = [t.strip() for t in str(tfs).split(",") if t.strip() in _TF_NS]
    if not requested:
        requested = ["1s"]
    loaded: Dict[str, Any] = {}
    errors: Dict[str, str] = {}
    try:
        _load_booktape(symbol, day, dd)
        loaded["booktape"] = True
    except Exception as e:
        errors["booktape"] = str(e)
    for t in requested:
        try:
            d = _load_day(symbol, day, dd, tz_name, tf=t)
            loaded[t] = len(d.ohl_ts)
        except Exception as e:
            errors[t] = str(e)
    return JSONResponse({"symbol": symbol, "day": day, "loaded": loaded, "errors": errors})


async def _aiter_stream(
    day: LoadedDay,
    start_ts_ns: int,
    speed: float,
    request: Request,
    what: str,
    max_idle_s: float = MAX_IDLE_SLEEP_S_DEFAULT,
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

    def _book_msg(i: int) -> Dict[str, Any]:
        bids = [[_price_to_float(day.bid_px[i][j]), int(day.bid_sz[i][j])] for j in range(10)]
        asks = [[_price_to_float(day.ask_px[i][j]), int(day.ask_sz[i][j])] for j in range(10)]
        return {"type": "book", "ts_event": int(day.mbp_ts[i]), "bids": bids, "asks": asks}

    def _trade_msg(i: int) -> Dict[str, Any]:
        return {
            "type": "trade",
            "ts_event": int(day.trd_ts[i]),
            "price": _price_to_float(day.trd_px[i]),
            "size": int(day.trd_sz[i]),
        }

    def _candle_msg(i: int) -> Dict[str, Any]:
        return {
            "type": "candle",
            # ts_event is the bar's CLOSE, i.e. the moment this bar became observable. Candles used
            # to carry no ts_event at all, so the client could not advance its playhead from them and
            # had to buffer every bar until an unrelated book/trade event moved the clock forward.
            "ts_event": int(day.ohl_ts[i]) + tf_ns,
            "t": int(day.ohl_ts[i]),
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
            yield emit({"type": "batch", "ts_event": ts0, "items": items})


async def _aiter_stream_multi(
    booktape: LoadedDay,
    ohlcv_by_tf: Dict[str, LoadedDay],
    start_ts_ns: int,
    speed: float,
    request: Request,
    include_booktrades: bool,
    max_idle_s: float = MAX_IDLE_SLEEP_S_DEFAULT,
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
        bids = [[_price_to_float(booktape.bid_px[i][j]), int(booktape.bid_sz[i][j])] for j in range(10)]
        asks = [[_price_to_float(booktape.ask_px[i][j]), int(booktape.ask_sz[i][j])] for j in range(10)]
        return {"type": "book", "ts_event": int(mbp_ts[i]), "bids": bids, "asks": asks}

    def _trade_msg(i: int) -> Dict[str, Any]:
        return {
            "type": "trade",
            "ts_event": int(trd_ts[i]),
            "price": _price_to_float(booktape.trd_px[i]),
            "size": int(booktape.trd_sz[i]),
        }

    def _candle_msg(tf: str, i: int) -> Dict[str, Any]:
        d = ohlcv_by_tf[tf]
        return {
            "type": "candle",
            "tf": tf,
            # See the note in _aiter_stream: ts_event is the bar CLOSE, the moment it is observable.
            "ts_event": int(d.ohl_ts[i]) + tf_ns_by_tf[tf],
            "t": int(d.ohl_ts[i]),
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
            yield emit({"type": "batch", "ts_event": ts0, "items": items})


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

    try:
        # Resolve the playhead timestamp against the base timeframe's OHLCV grid.
        # NOTE: run_in_threadpool -- a cold (symbol, day) is a multi-second, multi-gigabyte parquet
        # read. Doing it inline in this async endpoint blocked the whole event loop, freezing every
        # other request and every other client's in-flight stream.
        base_tf = tf_list[0] if tf_list else tf
        loaded = await run_in_threadpool(_load_day, symbol, day, data_path, tz_name, base_tf)
        if ts_ns is None:
            if ts is None:
                raise ValueError("Provide either ts or ts_ns")
            ts_ns = _parse_ts_et_to_ns(ts, tz_name)
        else:
            ts_ns = int(ts_ns)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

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
        raise HTTPException(status_code=400, detail=str(e)) from e

    start_ns = int(ts_ns)

    # Multiplexed mode: one stream carries book + trades + candles for every requested timeframe.
    if tf_list:
        ohlcv_by_tf: Dict[str, LoadedDay] = {}
        try:
            for t in tf_list:
                ohlcv_by_tf[t] = await run_in_threadpool(_load_day, symbol, day, data_path, tz_name, t)
        except Exception as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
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
        async for chunk in _aiter_stream(loaded, start_ns, speed, request, what=what, max_idle_s=max_idle_s):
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

