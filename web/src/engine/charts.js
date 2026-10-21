/**
 * Chart models and their Lightweight Charts views.
 *
 * Correctness rules carried over from the legacy UI:
 * - A bar becomes visible only once closed (open + tf <= playhead); later bars wait in `pending`.
 * - The in-progress bucket is built live from tape prints and never overwritten by a server bar.
 * - Every series on a chart derives from one renderable bar list, or LWC paints whitespace holes
 *   into the candlestick series and throws "Value is null" from its paint pass.
 * - Markers carry the bar's own (floored) time, in seconds, not the event's ns time.
 */
import {
  createChart, CandlestickSeries, HistogramSeries, LineSeries, createSeriesMarkers, CrosshairMode, LineStyle,
} from 'lightweight-charts';
import { S } from './state.js';
import { T, liveOrders, effectiveType } from './trading.js';
import { OV } from './overlay.js';
import { emit, requestFrame } from './store.js';
import { setErr } from './ui.js';
import { tfNs, secToEtLabel, nsToEt } from './time.js';
import { lsGet, lsSet } from './config.js';
import { emaPoints, smaPoints, vwapPoints, macdPoints } from './indicators.js';

export const COLORS = {
  up: '#2bd99f',
  down: '#ff5c7a',
  upVol: 'rgba(43,217,159,0.35)',
  downVol: 'rgba(255,92,122,0.35)',
  ema: '#b28dff',
  sma: '#ffc857',
  vwap: '#4ea8ff',
  macd: '#ffc857',
  signal: '#4ea8ff',
  text: 'rgba(214,224,240,0.72)',
  grid: 'rgba(148,163,184,0.06)',
  border: 'rgba(148,163,184,0.14)',
};

const CFG_KEY = 'tsim-charts-v1';
const DEFAULT_IND = { ema: true, sma: false, vwap: true, macd: false };
const DEFAULT_PERIODS = { ema: 9, sma: 20, vwap: 0, macdFast: 12, macdSlow: 26, macdSignal: 9 };
let seq = 0;

class ChartModel {
  constructor(cfg) {
    this.id = cfg.id || `c${++seq}`;
    this.tf = cfg.tf || '1m';
    this.ind = { ...DEFAULT_IND, ...(cfg.ind || {}) };
    this.periods = { ...DEFAULT_PERIODS, ...(cfg.periods || {}) };
    this.candles = [];
    this.liveBucket = null;
    this.pending = new Map();
    this.canLoadMore = true;
    this.loadingMore = false;
    this.needsSetData = true;
    this.fitNext = true;
    this.seriesFirstT = null;
    this.seriesLastT = null;
    this.indDirty = true;
    this.redraw = null;
    this.view = null;
    this.hud = null; // {t, o, h, l, c, v, live}
    this.loading = false;
  }
  toJSON() { return { id: this.id, tf: this.tf, ind: this.ind, periods: this.periods }; }
}

export const charts = new Map();

(function restore() {
  const saved = lsGet(CFG_KEY, null);
  const list = Array.isArray(saved) && saved.length ? saved : [{ tf: '1m' }, { tf: '10s' }];
  for (const c of list.slice(0, 4)) {
    const m = new ChartModel(c);
    charts.set(m.id, m);
  }
  seq = Math.max(seq, ...Array.from(charts.keys()).map((k) => Number(String(k).replace(/\D/g, '')) || 0));
})();

export function saveChartConfig() {
  lsSet(CFG_KEY, Array.from(charts.values()).map((c) => c.toJSON()));
  emit('charts');
}

export function addChartModel(tf = '1s') {
  if (charts.size >= 4) return null;
  const m = new ChartModel({ tf });
  charts.set(m.id, m);
  saveChartConfig();
  return m;
}

export function removeChartModel(id) {
  if (charts.size <= 1) return;
  const m = charts.get(id);
  if (m) unmountChart(m);
  charts.delete(id);
  saveChartConfig();
}

export function distinctChartTfs() {
  const set = new Set(Array.from(charts.values()).map((c) => c.tf));
  if (!set.size) set.add('1s');
  return Array.from(set);
}

// ---------- bar helpers ----------
const num = (v) => { if (v == null || v === '') return null; const n = Number(v); return Number.isFinite(n) ? n : null; };
const toSec = (ns) => { const v = Number(ns); return Number.isFinite(v) ? Math.floor(v / 1e9) : 0; };

function tvCandle(c) {
  if (!c) return null;
  const time = toSec(c.t);
  const open = num(c.o), high = num(c.h), low = num(c.l), close = num(c.c);
  if (open == null || high == null || low == null || close == null) return null;
  return { time, open, high, low, close };
}

function tvVol(c) {
  if (!tvCandle(c)) return null; // must stay exactly as strict as tvCandle (shared time scale)
  const vv = Number(c.v ?? 0);
  return { time: toSec(c.t), value: Number.isFinite(vv) ? vv : 0, color: Number(c.c) >= Number(c.o) ? COLORS.upVol : COLORS.downVol };
}

const renderable = (ch) => ch.candles.filter((c) => tvCandle(c) != null);

export function upsertCandleRaw(ch, c) {
  if (!ch || !c || !Number.isFinite(c.t)) return;
  const arr = ch.candles;
  const n = arr.length;
  if (n === 0 || c.t > arr[n - 1].t) arr.push(c);
  else if (c.t === arr[n - 1].t) arr[n - 1] = c;
  else {
    let lo = 0, hi = n - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      if (arr[mid].t < c.t) lo = mid + 1;
      else if (arr[mid].t > c.t) hi = mid - 1;
      else { arr[mid] = c; return; }
    }
    arr.splice(lo, 0, c);
  }
}

export function scheduleRedraw(ch) {
  if (ch.redraw) return;
  ch.redraw = requestFrame(() => { ch.redraw = null; drawChart(ch); });
}

/** Server bar from the stream. Buffered until closed; never replaces the live bucket. */
export function upsertCandle(ch, c) {
  if (!ch || !c || !Number.isFinite(c.t)) return;
  if (ch.liveBucket != null && c.t === ch.liveBucket) return;
  if (S.playheadNs != null && Number(c.t) + tfNs(ch.tf) > Number(S.playheadNs)) {
    ch.pending.set(Number(c.t), c);
    return;
  }
  const prevLastT = ch.candles.length ? Number(ch.candles[ch.candles.length - 1].t) : null;
  upsertCandleRaw(ch, c);
  const newLastT = ch.candles.length ? Number(ch.candles[ch.candles.length - 1].t) : null;
  if (newLastT == null || Number(c.t) !== newLastT || (prevLastT != null && newLastT < prevLastT)) ch.needsSetData = true;
  scheduleRedraw(ch);
}

export function flushPendingCandles(ch) {
  if (!ch || !ch.pending.size || S.playheadNs == null) return;
  const tfn = tfNs(ch.tf);
  const ready = [];
  for (const t of ch.pending.keys()) if (Number.isFinite(t) && t + tfn <= Number(S.playheadNs)) ready.push(t);
  if (!ready.length) return;
  ready.sort((a, b) => a - b);
  for (const t of ready) {
    const c = ch.pending.get(t);
    ch.pending.delete(t);
    if (ch.liveBucket != null && c?.t === ch.liveBucket) continue;
    upsertCandleRaw(ch, c);
  }
  ch.needsSetData = true;
  scheduleRedraw(ch);
}

/** Drives the in-progress bar from a tape print. */
export function updateChartFromTrade(ch, tsNs, price, size) {
  if (!ch || !Number.isFinite(tsNs) || !Number.isFinite(price)) return;
  const tfn = tfNs(ch.tf);
  const bucket = Math.floor(tsNs / tfn) * tfn;
  const last = ch.candles.length ? ch.candles[ch.candles.length - 1] : null;
  const vAdd = Number(size || 0);
  // A print older than the newest bar must not become the live bucket, or every later server bar
  // for that bucket would be discarded and the chart would freeze.
  if (last && last.t > bucket) return;
  ch.liveBucket = bucket;
  if (last && last.t === bucket) {
    last.c = price;
    last.h = Math.max(last.h, price);
    last.l = Math.min(last.l, price);
    last.v = Number(last.v || 0) + vAdd;
  } else {
    const o = last && last.c != null ? last.c : price;
    ch.candles.push({ t: bucket, o: last ? o : price, h: price, l: price, c: price, v: vAdd });
  }
  scheduleRedraw(ch);
  flushPendingCandles(ch);
}

export function clearChartData(ch) {
  ch.candles = [];
  ch.liveBucket = null;
  ch.pending.clear();
  ch.needsSetData = true;
  ch.seriesFirstT = null;
  ch.seriesLastT = null;
  ch.canLoadMore = true;
  drawChart(ch);
}

/** Loads the closed bars before the playhead and seeds the live bucket from `data.live`. */
export async function loadChartSnapshot(ch) {
  const tsNs = S.playheadNs ?? S.loadedStartNs;
  if (tsNs == null) return;
  const bars = { '1s': 900, '10s': 1200, '1m': 1200, '5m': 1200 }[ch.tf] || 900;
  const tf = ch.tf;
  ch.loading = true;
  emit(`chart:${ch.id}`);
  try {
    const resp = await fetch(`/api/candles_window?symbol=${encodeURIComponent(S.symbol)}&day=${encodeURIComponent(S.day)}&tf=${encodeURIComponent(tf)}&end_ts_ns=${encodeURIComponent(tsNs)}&bars=${bars}`);
    const data = await resp.json().catch(() => null);
    if (ch.tf !== tf) return; // timeframe changed while loading
    if (!resp.ok || !data) {
      const detail = String(data?.detail ?? 'Failed to load chart');
      setErr(detail);
      // Fall back to 1s only when this timeframe has no data on disk; an out-of-range seek fails
      // identically on every timeframe and must not destroy the chosen timeframe.
      const d = detail.toLowerCase();
      if (ch.tf !== '1s' && ['missing parquet', 'no ohlcv', 'ohlcv parquet is empty', '0 rows matched'].some((x) => d.includes(x))) {
        ch.tf = '1s';
        saveChartConfig();
        applyTfToView(ch);
        await loadChartSnapshot(ch);
        return;
      }
      clearChartData(ch);
      return;
    }
    ch.pending.clear();
    ch.canLoadMore = true;
    ch.fitNext = true;
    ch.seriesFirstT = null;
    ch.seriesLastT = null;
    ch.candles = [];
    const candles = (data.candles || []).filter((c) => c && Number.isFinite(c.t)).sort((a, b) => a.t - b.t);
    for (const c of candles) upsertCandleRaw(ch, c);

    if (S.playheadNs != null) {
      const tfn = tfNs(ch.tf);
      const liveBucket = Math.floor(Number(S.playheadNs) / tfn) * tfn;
      ch.liveBucket = liveBucket;
      let openPx = null;
      const idx = ch.candles.findIndex((x) => x.t === liveBucket);
      if (idx >= 0) { openPx = ch.candles[idx]?.o ?? null; ch.candles.splice(idx, 1); }
      const lv = data.live;
      if (lv && Number(lv.t) === liveBucket && Number.isFinite(Number(lv.c))) {
        ch.candles.push({ t: liveBucket, o: Number(lv.o), h: Number(lv.h), l: Number(lv.l), c: Number(lv.c), v: Number(lv.v) || 0 });
      } else {
        const initPx = Number(S.lastTrade?.price ?? ch.candles[ch.candles.length - 1]?.c ?? openPx);
        const o = Number.isFinite(openPx) ? openPx : (Number.isFinite(initPx) ? initPx : 0);
        const p = Number.isFinite(initPx) ? initPx : o;
        ch.candles.push({ t: liveBucket, o, h: p, l: p, c: p, v: 0 });
      }
    }
    ch.needsSetData = true;
    drawChart(ch);
  } finally {
    ch.loading = false;
    emit(`chart:${ch.id}`);
  }
}

async function loadMoreHistory(ch, bars = 500) {
  if (ch.loadingMore || !ch.canLoadMore || !ch.candles.length) return;
  const oldest = Number(ch.candles[0]?.t);
  if (!Number.isFinite(oldest)) return;
  ch.loadingMore = true;
  try {
    const resp = await fetch(`/api/candles_window?symbol=${encodeURIComponent(S.symbol)}&day=${encodeURIComponent(S.day)}&tf=${encodeURIComponent(ch.tf)}&end_ts_ns=${encodeURIComponent(oldest - 1)}&bars=${bars}`);
    const data = await resp.json().catch(() => null);
    if (!resp.ok || !data) return;
    const existing = new Set(ch.candles.map((c) => c.t));
    const toAdd = (data.candles || []).filter((c) => c && Number.isFinite(c.t) && !existing.has(c.t)).sort((a, b) => a.t - b.t);
    if (!toAdd.length) { ch.canLoadMore = false; return; }
    ch.candles = toAdd.concat(ch.candles);
    ch.needsSetData = true;
    drawChart(ch);
  } finally {
    ch.loadingMore = false;
  }
}

// ---------- view ----------
const withSeconds = (tf) => tf === '1s' || tf === '10s';

export function mountChart(ch, container) {
  unmountChart(ch);
  const timeFmt = (t) => (typeof t === 'number' ? secToEtLabel(t, true) : String(t ?? ''));
  const tv = createChart(container, {
    autoSize: true,
    layout: {
      background: { color: 'transparent' },
      textColor: COLORS.text,
      fontFamily: 'Inter, ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif',
      fontSize: 11,
      attributionLogo: false,
      panes: { separatorColor: COLORS.border, separatorHoverColor: 'rgba(78,168,255,0.25)' },
    },
    grid: { vertLines: { color: COLORS.grid }, horzLines: { color: COLORS.grid } },
    rightPriceScale: { borderColor: COLORS.border, scaleMargins: { top: 0.08, bottom: 0.24 } },
    timeScale: {
      borderColor: COLORS.border,
      timeVisible: true,
      secondsVisible: withSeconds(ch.tf),
      rightOffset: 6,
      tickMarkFormatter: (t) => (typeof t === 'number' ? secToEtLabel(t, withSeconds(ch.tf)) : ''),
    },
    crosshair: {
      mode: CrosshairMode.Normal,
      vertLine: { color: 'rgba(148,163,184,0.35)', labelBackgroundColor: '#1d2738' },
      horzLine: { color: 'rgba(148,163,184,0.35)', labelBackgroundColor: '#1d2738' },
    },
    localization: { timeFormatter: timeFmt },
  });
  const candles = tv.addSeries(CandlestickSeries, {
    upColor: COLORS.up, downColor: COLORS.down, wickUpColor: COLORS.up, wickDownColor: COLORS.down,
    borderUpColor: COLORS.up, borderDownColor: COLORS.down,
  });
  const vol = tv.addSeries(HistogramSeries, { priceScaleId: '', priceFormat: { type: 'volume' }, lastValueVisible: false, priceLineVisible: false });
  vol.priceScale().applyOptions({ scaleMargins: { top: 0.8, bottom: 0 } });

  const view = { tv, candles, vol, markers: createSeriesMarkers(candles, []), lines: [], ema: null, sma: null, vwap: null, macd: null };
  ch.view = view;

  tv.subscribeCrosshairMove((param) => {
    const d = param?.time ? param.seriesData?.get(candles) : null;
    if (!d) { ch.hudHover = null; emit(`chart:${ch.id}`); return; }
    const v = param.seriesData?.get(vol);
    ch.hudHover = { t: Number(param.time) * 1e9, o: d.open, h: d.high, l: d.low, c: d.close, v: v?.value ?? null };
    emit(`chart:${ch.id}`);
  });
  tv.timeScale().subscribeVisibleLogicalRangeChange((range) => {
    if (range && range.from < 50 && !ch.loadingMore && ch.canLoadMore) loadMoreHistory(ch, 500);
  });

  ch.needsSetData = true;
  ch.indDirty = true;
  ch.seriesFirstT = null;
  ch.seriesLastT = null;
  drawChart(ch);
  refreshPriceLines(ch);
}

export function unmountChart(ch) {
  if (!ch?.view) return;
  try { ch.view.tv.remove(); } catch { /* already torn down */ }
  ch.view = null;
}

export function applyTfToView(ch) {
  ch.view?.tv.applyOptions({ timeScale: { secondsVisible: withSeconds(ch.tf) } });
  emit(`chart:${ch.id}`);
}

function setData(ch) {
  const v = ch.view;
  const bars = renderable(ch);
  const ts = v.tv.timeScale();
  const prevRange = ts.getVisibleLogicalRange();
  const prevFirstT = ch.seriesFirstT;
  try {
    v.candles.setData(bars.map(tvCandle));
    v.vol.setData(bars.map(tvVol));
    ch.seriesFirstT = bars.length ? Number(bars[0].t) : null;
    ch.seriesLastT = bars.length ? Number(bars[bars.length - 1].t) : null;
    // Only auto-fit on a fresh load; refitting on every setData zooms out periodically.
    if (ch.fitNext) {
      ch.fitNext = false;
      const n = bars.length;
      if (n > 150) ts.setVisibleLogicalRange({ from: n - 150, to: n + 6 });
      else ts.fitContent();
    } else if (prevRange) {
      // Keep the user on the same bars when history is prepended (count bars older than before).
      let delta = 0;
      if (prevFirstT != null) while (delta < bars.length && Number(bars[delta].t) < prevFirstT) delta++;
      ts.setVisibleLogicalRange(delta > 0 ? { from: prevRange.from + delta, to: prevRange.to + delta } : prevRange);
    }
  } catch (e) {
    setErr(`Chart setData failed (tf=${ch.tf}): ${e?.message ?? e}`);
  }
  ch.indDirty = true;
  applyMarkers(ch);
}

/** Pushes every bar newer than the series' last bar, plus that last bar (updated in place). */
function updateLast(ch) {
  const v = ch.view;
  const n = ch.candles.length;
  if (!n) return;
  if (ch.seriesLastT == null) { setData(ch); return; }
  let i = n - 1;
  while (i >= 0 && Number(ch.candles[i].t) > ch.seriesLastT) i--;
  const start = i >= 0 && Number(ch.candles[i].t) === ch.seriesLastT ? i : i + 1;
  try {
    for (let j = start; j < n; j++) {
      const bar = ch.candles[j];
      const c = tvCandle(bar);
      if (!c) continue;
      v.candles.update(c);
      v.vol.update(tvVol(bar));
      ch.seriesLastT = Number(bar.t);
    }
  } catch (e) {
    setErr(`Chart update failed (tf=${ch.tf}): ${e?.message ?? e}`);
  }
  ch.indDirty = true;
}

function ensureLine(ch, key, on, color, pane = 0) {
  const v = ch.view;
  if (on && !v[key]) v[key] = v.tv.addSeries(LineSeries, { color, lineWidth: 2, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false }, pane);
  if (!on && v[key]) { v.tv.removeSeries(v[key]); v[key] = null; }
}

function renderIndicators(ch) {
  if (!ch.indDirty) return;
  ch.indDirty = false;
  const v = ch.view;
  ensureLine(ch, 'ema', ch.ind.ema, COLORS.ema);
  ensureLine(ch, 'sma', ch.ind.sma, COLORS.sma);
  ensureLine(ch, 'vwap', ch.ind.vwap, COLORS.vwap);
  if (ch.ind.macd && !v.macd) {
    const hist = v.tv.addSeries(HistogramSeries, { priceLineVisible: false, lastValueVisible: false }, 1);
    const line = v.tv.addSeries(LineSeries, { color: COLORS.macd, lineWidth: 1.5, priceLineVisible: false, lastValueVisible: false }, 1);
    const sig = v.tv.addSeries(LineSeries, { color: COLORS.signal, lineWidth: 1.5, priceLineVisible: false, lastValueVisible: false }, 1);
    v.macd = { hist, line, sig };
    try { v.tv.panes()[1]?.setHeight(110); } catch { /* pane API varies */ }
  } else if (!ch.ind.macd && v.macd) {
    for (const s of Object.values(v.macd)) v.tv.removeSeries(s);
    v.macd = null;
  }
  const bars = renderable(ch);
  if (!bars.length) return;
  const p = ch.periods;
  try {
    if (v.ema) v.ema.setData(emaPoints(bars, p.ema));
    if (v.sma) v.sma.setData(smaPoints(bars, p.sma));
    if (v.vwap) v.vwap.setData(vwapPoints(bars, p.vwap));
    if (v.macd) {
      const m = macdPoints(bars, p.macdFast, p.macdSlow, p.macdSignal, COLORS.upVol, COLORS.downVol);
      v.macd.hist.setData(m.histPts);
      v.macd.line.setData(m.macPts);
      v.macd.sig.setData(m.sigPts);
    }
  } catch (e) {
    console.error('indicator setData failed', e);
  }
}

export function drawChart(ch) {
  if (!ch?.view) return;
  if (ch.needsSetData) { ch.needsSetData = false; setData(ch); }
  else updateLast(ch);
  renderIndicators(ch);
  const last = ch.candles[ch.candles.length - 1];
  if (last) {
    ch.hud = { t: last.t, o: last.o, h: last.h, l: last.l, c: last.c, v: last.v };
    emit(`chart:${ch.id}`);
  }
}

export function setIndicators(ch, ind, periods) {
  if (ind) ch.ind = { ...ch.ind, ...ind };
  if (periods) {
    const p = { ...ch.periods, ...periods };
    p.ema = Math.max(2, Math.floor(p.ema) || 9);
    p.sma = Math.max(2, Math.floor(p.sma) || 20);
    p.vwap = Math.max(0, Math.floor(p.vwap) || 0);
    p.macdFast = Math.max(2, Math.floor(p.macdFast) || 12);
    p.macdSlow = Math.max(p.macdFast + 1, Math.floor(p.macdSlow) || 26);
    p.macdSignal = Math.max(1, Math.floor(p.macdSignal) || 9);
    ch.periods = p;
  }
  ch.indDirty = true;
  saveChartConfig();
  drawChart(ch);
}

// ---------- markers & price lines ----------
function markerTime(ch, ns) {
  const tfSec = Math.max(1, Math.round(tfNs(ch.tf) / 1e9));
  return Math.floor(toSec(ns) / tfSec) * tfSec;
}

function markersFor(ch) {
  const out = [];
  if (OV.showMine) {
    for (const f of T.fills) {
      if (f?.ts_ns == null || String(f.symbol).toUpperCase() !== S.symbol.toUpperCase()) continue;
      const buy = f.side === 'BUY';
      out.push({
        time: markerTime(ch, f.ts_ns), position: buy ? 'belowBar' : 'aboveBar',
        color: buy ? '#4e8dff' : '#ffb547', shape: buy ? 'arrowUp' : 'arrowDown',
        text: `${buy ? 'B' : 'S'} ${f.qty} @ ${Number(f.price).toFixed(2)}`,
      });
    }
  }
  const bs = OV.botSession;
  if (bs) {
    if (OV.botShowFills) {
      for (const f of bs.fills || []) {
        const buy = String(f.side).toUpperCase() === 'BUY';
        const tag = String(f.tag || '');
        out.push({
          time: markerTime(ch, f.ts_ns), position: buy ? 'belowBar' : 'aboveBar',
          color: buy ? COLORS.up : (tag === 'bailout' ? '#ff9f43' : COLORS.down), shape: buy ? 'arrowUp' : 'arrowDown',
          text: `BOT ${buy ? 'BUY' : 'SELL'} ${f.qty} @ ${Number(f.price).toFixed(2)}${tag ? ` ${tag}` : ''}`,
        });
      }
    }
    if (OV.botShowRejects) {
      for (const c of bs.candidates || []) {
        if (c.outcome === 'emitted') continue;
        const gates = (c.failed_gates || []).join(', ');
        out.push({ time: markerTime(ch, c.ts_ns), position: 'belowBar', color: 'rgba(148,163,184,0.8)', shape: 'circle', text: gates ? `x ${gates}` : 'x rejected' });
      }
    }
  }
  // Markers must be ascending or LWC silently misbehaves.
  out.sort((a, b) => a.time - b.time);
  return out;
}

function applyMarkers(ch) {
  if (!ch?.view) return;
  try { ch.view.markers.setMarkers(markersFor(ch)); } catch (e) { console.warn('marker apply failed', e); }
}

export function refreshMarkers() {
  for (const ch of charts.values()) applyMarkers(ch);
}

/** Dashed lines for the position's average cost and every working order on the loaded symbol. */
export function refreshPriceLines(ch) {
  const v = ch?.view;
  if (!v) return;
  for (const l of v.lines) { try { v.candles.removePriceLine(l); } catch { /* series gone */ } }
  v.lines = [];
  const sym = S.symbol.toUpperCase();
  const add = (price, color, title, style = LineStyle.Dashed) => {
    if (!Number.isFinite(Number(price))) return;
    v.lines.push(v.candles.createPriceLine({ price: Number(price), color, lineWidth: 1, lineStyle: style, axisLabelVisible: true, title }));
  };
  const pos = T.positions.get(sym);
  if (pos && pos.shares !== 0 && pos.avgCost != null) add(pos.avgCost, '#c3cee3', `${pos.shares > 0 ? 'LONG' : 'SHORT'} ${Math.abs(pos.shares)}`, LineStyle.Solid);
  for (const o of liveOrders()) {
    if (o.symbol !== sym) continue;
    const color = o.side === 'BUY' ? COLORS.up : COLORS.down;
    const et = effectiveType(o);
    const rem = o.qty - o.filledQty;
    if (o.limitPx != null && (et === 'LMT' || o.type === 'STOPLMT')) add(o.limitPx, color, `${o.side} ${rem} LMT`);
    if (o.stopPx != null && !o.triggered) add(o.stopPx, '#ffb547', `${o.side} ${rem} STP`, LineStyle.Dotted);
  }
}

export const hudTimeLabel = (ns) => (ns == null ? '' : nsToEt(ns).slice(11, 19));
