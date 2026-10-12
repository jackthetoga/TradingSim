/**
 * Replay controller: snapshot load, the multiplexed SSE stream, the ordered event queue, the
 * monotonic playhead, and every way of moving it (play, pause, jump, skip, next setup, blind).
 */
import { S, nowNs, classifyTrade, tsString } from './state.js';
import { emit, bus, requestFrame, cancelFrame } from './store.js';
import { setErr, setStatus } from './ui.js';
import { nsToEt, nsToEtHms, splitEtStamp } from './time.js';
import { lsSet, getJson, postJson } from './config.js';
import {
  charts, distinctChartTfs, loadChartSnapshot, clearChartData, upsertCandle, flushPendingCandles,
  updateChartFromTrade, saveChartConfig, applyTfToView, addChartModel, removeChartModel,
} from './charts.js';
import { T, maybeTriggerStopsFromTrade, maybeFillFromTrade, maybeFillOrders, resetTradingToTime } from './trading.js';

export const SPEEDS = [0.5, 1, 2, 5, 10, 30, 60];
const TAPE_MAX = 250;
const MAX_PROCESS_PER_FRAME = 2000;
// A hidden tab's timers wake about once a second, so each starved wake must clear a full second.
const MAX_PROCESS_STARVED = 20000;
// rAF stops in a background tab while SSE keeps delivering: cap the queue rather than replaying
// a multi-minute backlog against stale state on refocus.
const MAX_PENDING = 20000;
const NEXT_SETUP_LEAD_NS = 90e9;

let sse = null;
let pending = []; // ordered {k:'b'|'t', m}: books and trades share one queue so fills see the book of their own moment
let pendingMaxTs = null;
let flushHandle = null;
let dropped = 0;
let lastTapeTs = null;
let snapshotToken = 0;
let lastClockSec = null;

export function setSession({ symbol, day, time }) {
  if (symbol != null) S.symbol = String(symbol).trim().toUpperCase();
  if (day != null) S.day = String(day).trim();
  if (time != null) S.time = String(time).length === 5 ? `${time}:00` : String(time);
  emit('session');
}

function setTsFromNs(ns) {
  const p = splitEtStamp(nsToEt(ns));
  if (p) { S.day = p.day; S.time = p.time; }
  emit('session');
}

export function updatePlayhead(ns) {
  const v = Number(ns);
  if (ns == null || !Number.isFinite(v)) return;
  if (S.playheadNs != null && v <= S.playheadNs) return;
  S.playheadNs = v;
  const sec = Math.floor(v / 1e9);
  if (sec !== lastClockSec) { lastClockSec = sec; emit('clock'); }
  for (const ch of charts.values()) flushPendingCandles(ch);
  bus.emit('playhead', v);
}

function pushTape(trades) {
  // `trades` newest-first.
  const rows = [];
  for (const tr of trades) {
    const price = Number(tr.price);
    rows.push({ id: ++S.tapeSeq, ts: Number(tr.ts_event), price, size: Number(tr.size), side: classifyTrade(price) });
  }
  S.tape = rows.concat(S.tape).slice(0, TAPE_MAX);
}

// ---------- stream ----------
export function stopStream() {
  if (sse) { try { sse.close(); } catch { /* closed */ } sse = null; }
  // Drop events that arrived but were not flushed, or they would apply after a new snapshot.
  if (flushHandle) { cancelFrame(flushHandle); flushHandle = null; }
  pending = [];
  pendingMaxTs = null;
  dropped = 0;
}

function enqueue(kind, m) {
  if (pending.length >= MAX_PENDING) {
    pending.shift();
    dropped++;
    if (dropped % 1000 === 1) setStatus(`Falling behind: dropped ${dropped} events (speed too high for this tab)`);
  }
  pending.push({ k: kind, m });
  const ts = Number(m?.ts_event);
  if (Number.isFinite(ts)) pendingMaxTs = pendingMaxTs == null ? ts : Math.max(pendingMaxTs, ts);
  if (!flushHandle) flushHandle = requestFrame((starved) => { flushHandle = null; flush(starved); });
}

function flush(starved) {
  const events = pending;
  const maxTs = pendingMaxTs;
  pending = [];
  pendingMaxTs = null;
  const cap = starved ? MAX_PROCESS_STARVED : MAX_PROCESS_PER_FRAME;
  const proc = events.length > cap ? events.slice(0, cap) : events;
  const remainder = events.length > cap ? events.slice(cap) : [];

  const trades = [];
  let sawBook = false;
  let lastProcTs = null;
  for (const ev of proc) {
    const m = ev?.m;
    if (!m) continue;
    const ts = Number(m.ts_event);
    if (Number.isFinite(ts)) lastProcTs = ts;
    if (ev.k === 'b') { S.book = m; sawBook = true; continue; }
    // Guard against a resume from an older playhead making the tape jump backwards.
    if (lastTapeTs != null && m.ts_event < lastTapeTs) continue;
    lastTapeTs = m.ts_event;
    S.lastTrade = m;
    try { maybeTriggerStopsFromTrade(m); } catch (e) { console.error(e); }
    try { maybeFillFromTrade(m); } catch (e) { console.error(e); }
    for (const ch of charts.values()) updateChartFromTrade(ch, Number(m.ts_event), Number(m.price), Number(m.size));
    trades.push(m);
  }
  if (trades.length) pushTape(trades.slice(-TAPE_MAX).reverse());
  if (sawBook || trades.length) {
    try { maybeFillOrders(); } catch (e) { console.error(e); }
    emit('market', 'trading');
  }
  if (remainder.length) {
    pending = remainder.concat(pending);
    pendingMaxTs = maxTs;
    if (lastProcTs != null) updatePlayhead(lastProcTs);
    if (!flushHandle) flushHandle = requestFrame((s) => { flushHandle = null; flush(s); });
    return;
  }
  if (maxTs != null) updatePlayhead(maxTs);
}

function startStream(tsNs) {
  setErr('');
  stopStream();
  const tfs = distinctChartTfs().join(',');
  setStatus(`Playing @ ${S.speed}x`);
  sse = new EventSource(`/api/stream?symbol=${encodeURIComponent(S.symbol)}&day=${encodeURIComponent(S.day)}&ts_ns=${encodeURIComponent(tsNs)}&speed=${encodeURIComponent(S.speed)}&what=all&tfs=${encodeURIComponent(tfs)}`);
  sse.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    const one = (m) => {
      if (!m || !m.type) return;
      if (m.type === 'book') enqueue('b', m);
      else if (m.type === 'trade') {
        const px = Number(m.price);
        if (Number.isFinite(px)) {
          const st = S.sessionStats;
          if (st.open == null) st.open = px;
          st.hi = st.hi == null ? px : Math.max(st.hi, px);
          st.lo = st.lo == null ? px : Math.min(st.lo, px);
        }
        enqueue('t', m);
      } else if (m.type === 'candle') {
        // ts_event is the bar's close: the clock has reached it, so advance before routing.
        const closeTs = Number(m.ts_event);
        if (Number.isFinite(closeTs)) {
          pendingMaxTs = pendingMaxTs == null ? closeTs : Math.max(pendingMaxTs, closeTs);
          updatePlayhead(closeTs);
        }
        for (const ch of charts.values()) if (ch.tf === m.tf) upsertCandle(ch, m);
      } else if (m.type === 'eos') {
        setStatus('Paused (end of data)');
        stopStream();
        S.isPaused = true;
        emit('replay');
      }
    };
    if (msg.type === 'batch' && Array.isArray(msg.items)) for (const it of msg.items) one(it);
    else one(msg);
  };
  sse.onerror = () => {
    setStatus('');
    setErr('Stream error (check server logs).');
    stopStream();
    S.isPaused = true;
    emit('replay');
  };
}

function restartStream() {
  if (S.isPaused) return;
  const ts = S.playheadNs ?? S.loadedStartNs;
  if (ts != null) startStream(ts);
}

// ---------- snapshot ----------
async function loadSnapshot() {
  setErr('');
  setStatus('Loading snapshot…');
  const token = ++snapshotToken;
  S.loading = true;
  emit('replay');
  S.lastTrade = null;
  try {
    const resp = await fetch(`/api/snapshot?symbol=${encodeURIComponent(S.symbol)}&day=${encodeURIComponent(S.day)}&ts=${encodeURIComponent(tsString())}&tf=1s`);
    const data = await resp.json().catch(() => null);
    if (token !== snapshotToken) return null;
    if (!resp.ok || !data) {
      const detail = data?.detail ?? `Failed to load snapshot (HTTP ${resp.status})`;
      setErr(typeof detail === 'string' ? detail : JSON.stringify(detail));
      setStatus('');
      return null;
    }
    S.book = data.book || { bids: [], asks: [] };
    const trs = Array.isArray(data.trades) ? data.trades : [];
    let best = null;
    for (const tr of trs) if (tr && Number.isFinite(Number(tr.ts_event)) && (!best || Number(tr.ts_event) > Number(best.ts_event))) best = tr;
    S.lastTrade = best;
    S.tape = [];
    pushTape(trs.slice(-TAPE_MAX).reverse());

    const cs = Array.isArray(data.candles) ? data.candles : [];
    if (cs.length) {
      const hs = cs.map((c) => Number(c?.h)).filter(Number.isFinite);
      const ls = cs.map((c) => Number(c?.l)).filter(Number.isFinite);
      S.sessionStats = {
        open: Number.isFinite(Number(cs[0]?.o)) ? Number(cs[0].o) : null,
        hi: hs.length ? Math.max(...hs) : null,
        lo: ls.length ? Math.min(...ls) : null,
        pcl: Number(cs.length >= 2 ? cs[cs.length - 2]?.c : cs[0]?.o) || null,
      };
    } else S.sessionStats = { open: null, hi: null, lo: null, pcl: null };

    S.loadedStartNs = data.ts_effective;
    S.playheadNs = data.ts_effective;
    lastClockSec = null;
    lastTapeTs = S.playheadNs == null ? null : Number(S.playheadNs);
    resetTradingToTime(S.playheadNs);
    bus.emit('loaded', { symbol: S.symbol, day: S.day, ns: S.playheadNs });
    emit('market', 'clock', 'trading');

    // Load every chart concurrently and isolate failures, so one bad chart never leaves the others
    // showing the previous time while the book and tape moved on.
    const list = Array.from(charts.values());
    const results = await Promise.allSettled(list.map((ch) => loadChartSnapshot(ch)));
    if (token !== snapshotToken) return null;
    results.forEach((r, i) => {
      if (r.status === 'rejected') {
        setErr(`Chart ${list[i].tf} failed to load: ${r.reason?.message ?? r.reason}`);
        clearChartData(list[i]);
      }
    });
    for (const tr of trs) for (const ch of charts.values()) updateChartFromTrade(ch, Number(tr.ts_event), Number(tr.price), Number(tr.size));
    if (data.warning) setErr(String(data.warning));
    setStatus(`Ready at ${nsToEtHms(data.ts_effective)} ET`);
    S.isPaused = true;
    fetch(`/api/warm?symbol=${encodeURIComponent(S.symbol)}&day=${encodeURIComponent(S.day)}&tfs=${encodeURIComponent('1s,10s,1m,5m')}`).catch(() => {});
    if (!S.blindMode) lsSet('tsim-last-session', { symbol: S.symbol, day: S.day, time: S.time });
    return data;
  } finally {
    if (token === snapshotToken) { S.loading = false; emit('replay'); }
  }
}

export async function doLoad() {
  stopStream();
  S.isPaused = true;
  emit('replay');
  const snap = await loadSnapshot();
  if (!snap) return null;
  refreshTimelineBounds();
  return snap;
}

export async function doPlay() {
  // A second Play while playing restarts from the playhead; it must never fall through to a
  // snapshot reload, which would rewind and wipe every order and fill of the session.
  if (!S.isPaused) { stopStream(); S.isPaused = true; }
  if (S.playheadNs == null) {
    const snap = await loadSnapshot();
    if (!snap) return;
  }
  S.isPaused = false;
  startStream(S.playheadNs ?? S.loadedStartNs);
  emit('replay');
}

export function doPause() {
  setStatus('Paused');
  stopStream();
  S.isPaused = true;
  emit('replay');
}

export function togglePlay() {
  if (S.isPaused) return doPlay();
  return doPause();
}

export function setSpeed(v) {
  S.speed = Number(v);
  emit('replay');
  if (!S.isPaused) restartStream();
}

export function stepSpeed(dir) {
  let i = SPEEDS.indexOf(Number(S.speed));
  if (i < 0) i = SPEEDS.findIndex((x) => x >= Number(S.speed));
  if (i < 0) i = SPEEDS.length - 1;
  const next = SPEEDS[Math.max(0, Math.min(SPEEDS.length - 1, i + (dir > 0 ? 1 : -1)))];
  if (next === S.speed) return;
  setSpeed(next);
  setStatus(`Speed ${next}x`);
}

export async function setChartTf(ch, tf) {
  ch.tf = tf;
  saveChartConfig();
  applyTfToView(ch);
  await loadChartSnapshot(ch);
  // Restart so the new timeframe joins the multiplexed candle set.
  restartStream();
  S.sessionBounds = null;
  refreshTimelineBounds();
}

export async function addChart(tf = '1s') {
  const ch = addChartModel(tf);
  if (!ch) return;
  if (S.playheadNs != null) await loadChartSnapshot(ch);
  restartStream();
  refreshTimelineBounds();
}

export function removeChart(id) {
  removeChartModel(id);
  restartStream();
  refreshTimelineBounds();
}

// ---------- timeline ----------
async function fetchSessionBounds(symbol, day) {
  const tfs = Array.from(new Set(['1s', ...distinctChartTfs()]));
  const metas = await Promise.all(tfs.map((tf) => getJson(`/api/metadata?symbol=${encodeURIComponent(symbol)}&day=${encodeURIComponent(day)}&tf=${encodeURIComponent(tf)}`)
    .then((r) => (r.ok ? r.data : null)).catch(() => null)));
  // Latest start and earliest end across every open pane (a 5m chart refuses its last bucket).
  let startNs = null, endNs = null;
  for (const m of metas) {
    if (!m) continue;
    const e = Number(m.seekable_end_ns ?? m.end_ns);
    if (Number.isFinite(e) && e > 0) endNs = endNs == null ? e : Math.min(endNs, e);
    const s = Number(m.start_ns);
    if (Number.isFinite(s) && s > 0) startNs = startNs == null ? s : Math.max(startNs, s);
  }
  return { startNs, endNs };
}

export async function refreshTimelineBounds() {
  const key = `${S.symbol}|${S.day}|${distinctChartTfs().join(',')}`;
  if (S.sessionBounds?.key === key) return;
  const b = await fetchSessionBounds(S.symbol, S.day);
  S.sessionBounds = b.startNs != null && b.endNs != null && b.endNs > b.startNs ? { key, ...b } : null;
  emit('clock');
}

/** Clamps a jump target to the session and to blind mode's forward-only rule. Null = refuse. */
export function jumpTarget(curNs, targetNs, bounds, forwardOnly) {
  let t = Number(targetNs);
  if (!Number.isFinite(t)) return null;
  if (bounds) t = Math.min(bounds.endNs, Math.max(bounds.startNs, t));
  if (forwardOnly && curNs != null && t < Number(curNs)) return null;
  return Math.round(t);
}

/** Moves to an absolute time, resuming if playing. Going back prunes later fills, so it asks first. */
export async function jumpToNs(targetNs) {
  const cur = nowNs();
  if (cur == null) { setErr('Load a session before jumping.'); return; }
  const t = jumpTarget(cur, targetNs, S.sessionBounds, S.blindMode);
  if (t == null) { setErr('Blind mode: the replay clock only moves forward.'); return; }
  const lost = T.fills.filter((f) => Number(f.ts_ns) > t).length;
  if (lost && !window.confirm(`Rewinding to ${nsToEtHms(t)} removes ${lost} fill(s) made after that time. Continue?`)) return;
  const wasPlaying = !S.isPaused;
  stopStream();
  S.isPaused = true;
  setTsFromNs(t);
  await doLoad();
  if (wasPlaying) await doPlay();
}

export function jumpBySeconds(sec) {
  const cur = nowNs();
  if (cur == null) { setErr('Load a session before jumping.'); return; }
  return jumpToNs(Number(cur) + Number(sec) * 1e9);
}

export async function doSkipToEnd() {
  if (S.blindMode) return;
  stopStream();
  S.isPaused = true;
  emit('replay');
  setStatus('Finding end of data…');
  const { endNs } = await fetchSessionBounds(S.symbol, S.day);
  if (endNs == null) { setStatus(''); setErr('Skip to end failed: could not find the end of this session.'); return; }
  setTsFromNs(endNs);
  await doLoad();
}

export async function doNextSetup() {
  const after = nowNs();
  if (!S.symbol || !S.day || after == null) { setErr('Load a session before jumping to the next setup.'); return; }
  const wasPlaying = !S.isPaused;
  setStatus('Finding next setup…');
  const { ok, status, data } = await getJson(`/api/next_setup?symbol=${encodeURIComponent(S.symbol)}&day=${encodeURIComponent(S.day)}&after_ts_ns=${encodeURIComponent(after)}`);
  if (!ok || !data) { setErr(`Next setup failed: ${data?.detail ?? status}`); setStatus(''); return; }
  if (!data.found) { setStatus(data.detail || 'No more setups detected after this point.'); return; }
  // Never land past the setup and never rewind (the candidate is strictly after `after`).
  const target = Math.max(Number(after), Number(data.ts_ns) - NEXT_SETUP_LEAD_NS);
  stopStream();
  S.isPaused = true;
  setTsFromNs(target);
  await doLoad();
  const inS = Math.max(0, Math.round((Number(data.ts_ns) - target) / 1e9));
  setStatus(`Next setup (${data.detector ?? 'setup'}${data.grade ? `, ${data.grade}` : ''}) in ~${inS}s · ${data.remaining} left`);
  if (wasPlaying) await doPlay();
}

/** Loads a session picked from the catalog (or anywhere else) at its start time. */
export async function openSession(symbol, day, ts) {
  const p = splitEtStamp(ts);
  setSession({ symbol, day, time: p?.time ?? S.time });
  return doLoad();
}

// ---------- blind mode ----------
// Symbol/day/time are locked and Load/Skip disabled: with only Play, Pause and Next Setup the
// clock only moves forward, so a bad entry cannot be quietly rewound and untaken.
export function enterBlind(view) {
  S.blindMode = true;
  S.blindAlias = view.alias;
  const p = splitEtStamp(view.ts);
  setSession({ symbol: view.alias, day: view.day, time: p?.time ?? S.time });
  emit('blind');
}

export async function startBlindDay(ensurePractice) {
  stopStream();
  S.isPaused = true;
  emit('replay');
  setErr('');
  setStatus('Picking a blind day…');
  const { ok, status, data } = await postJson('/api/blind/start', {});
  if (!ok || !data?.alias) { setErr(`Blind start failed: ${data?.detail ?? status}`); setStatus(''); return; }
  enterBlind(data);
  await ensurePractice?.();
  await doLoad();
  setStatus(`Blind day loaded as ${data.alias}. Play when ready.`);
}

export async function exitBlindDay(reveal = true) {
  if (reveal && S.blindAlias) {
    const { ok, data } = await postJson('/api/blind/reveal', { alias: S.blindAlias }).catch(() => ({}));
    if (ok && data?.symbol) setStatus(`Blind reveal: ${S.blindAlias} was ${data.symbol} on ${data.day}`);
  }
  S.blindMode = false;
  S.blindAlias = null;
  emit('blind', 'session');
}
