/** Overlays an exported rcbot backtest on the replay and drives the run-wide review queue. */
import { S } from './state.js';
import { emit, bus } from './store.js';
import { setStatus } from './ui.js';
import { getJson, postJson } from './config.js';
import { OV } from './overlay.js';
import { refreshMarkers } from './charts.js';
import { openSession, setSession, doLoad, stopStream } from './replay.js';
import { nsToEt, splitEtStamp } from './time.js';

export const BOT = {
  runs: [],
  run: null,
  review: { items: [], mode: 'trade', index: 0, complete: true, saving: false, status: '' },
};

/** "when · name · sessions · range · params…" -> short label plus the remaining detail. */
export function botRunLabel(r) {
  const parts = String(r?.title || r?.run_id || '').split(' · ').map((x) => x.trim()).filter(Boolean);
  const head = parts.slice(0, 2).join(' · ') || String(r?.run_id || '');
  const pnl = Number(r?.pnl);
  const res = `${Number(r?.trades) || 0} trades, ${Number.isFinite(pnl) ? (pnl >= 0 ? '+' : '') + pnl.toFixed(2) : '—'}`;
  return { short: `${head} — ${res}${r?.stressed ? ' [stressed]' : ''}`, detail: parts.slice(2).join(' · ') };
}

export function candidateFactors(c) {
  if (Array.isArray(c?.blocking_factors)) return c.blocking_factors;
  if (c?.outcome !== 'emitted' && Array.isArray(c?.failed_gates)) return c.failed_gates;
  return [];
}

export async function scanBotRuns() {
  const { ok, data } = await getJson('/api/botruns').catch(() => ({}));
  BOT.runs = ok ? data?.runs || [] : [];
  emit('bot');
}

export async function loadBotSession() {
  if (!BOT.run || !S.symbol || !S.day) { OV.botSession = null; refreshMarkers(); emit('bot'); return; }
  const { ok, data } = await getJson(`/api/botrun?run=${encodeURIComponent(BOT.run)}&symbol=${encodeURIComponent(S.symbol)}&day=${encodeURIComponent(S.day)}`).catch(() => ({}));
  OV.botSession = ok ? data : null;
  refreshMarkers();
  emit('bot');
}

export const reviewQueue = () => BOT.review.items.filter((x) => x.item_type === BOT.review.mode);
export function reviewCurrent() {
  const q = reviewQueue();
  if (!q.length) return null;
  BOT.review.index = Math.max(0, Math.min(BOT.review.index, q.length - 1));
  return q[BOT.review.index];
}

export async function selectBotRun(runId) {
  BOT.run = runId || null;
  const rv = BOT.review;
  rv.items = []; rv.index = 0; rv.complete = true; rv.status = '';
  if (BOT.run) {
    const { ok, data } = await getJson(`/api/botreviews?run=${encodeURIComponent(BOT.run)}`).catch(() => ({}));
    if (ok && data) {
      rv.items = Array.isArray(data.items) ? data.items : [];
      rv.complete = data.complete_blocking_factors !== false;
      if (!reviewQueue().length && rv.items.some((x) => x.item_type === 'near_miss')) rv.mode = 'near_miss';
    } else setStatus(`Bot review load failed: ${data?.detail ?? 'error'}`);
  }
  emit('bot');
  const item = reviewCurrent();
  if (item) await openReviewItem(item, 'before');
  else await loadBotSession();
}

export async function openReviewItem(item, phase = 'before') {
  const ns = Number(phase === 'after' ? item?.after_ts_ns : item?.before_ts_ns);
  if (!item || !Number.isFinite(ns) || ns <= 0) return;
  await openSession(item.symbol, item.day, nsToEt(ns));
}

export async function saveReviewNote(note) {
  const item = reviewCurrent();
  if (!item) return true;
  BOT.review.saving = true;
  BOT.review.status = 'Saving…';
  emit('bot');
  try {
    const { ok, data } = await postJson('/api/botreviews', { run: BOT.run, candidate_id: item.candidate_id, note });
    if (!ok || !data) throw new Error(data?.detail || 'save failed');
    item.review = data.review;
    BOT.review.status = 'Saved';
    return true;
  } catch (e) {
    BOT.review.status = `Save failed: ${e?.message ?? e}`;
    return false;
  } finally {
    BOT.review.saving = false;
    emit('bot');
  }
}

export async function navigateReview(delta) {
  const q = reviewQueue();
  if (!q.length) return;
  BOT.review.index = Math.max(0, Math.min(BOT.review.index + delta, q.length - 1));
  emit('bot');
  await openReviewItem(reviewCurrent(), 'before');
}

export async function setReviewMode(mode) {
  BOT.review.mode = mode === 'near_miss' ? 'near_miss' : 'trade';
  BOT.review.index = 0;
  emit('bot');
  const item = reviewCurrent();
  if (item) await openReviewItem(item, 'before');
}

export async function selectCandidate(candidateId) {
  const item = BOT.review.items.find((x) => x.candidate_id === candidateId);
  if (!item) return false;
  BOT.review.mode = item.item_type;
  BOT.review.index = reviewQueue().findIndex((x) => x.candidate_id === candidateId);
  emit('bot');
  await openReviewItem(item, 'before');
  return true;
}

/** Rewinds to a minute before a structure so it can be watched forming. */
export async function botSeekTo(tsNs) {
  const ns = Number(tsNs);
  if (!Number.isFinite(ns) || ns <= 0) return;
  stopStream();
  const p = splitEtStamp(nsToEt(ns - 60e9));
  setSession({ time: p?.time });
  await doLoad();
}

export function setBotToggles({ fills, rejects }) {
  if (fills != null) OV.botShowFills = !!fills;
  if (rejects != null) OV.botShowRejects = !!rejects;
  refreshMarkers();
  emit('bot');
}

bus.on('loaded', () => { if (BOT.run) loadBotSession(); });
