/**
 * Practice sessions journal every fill, load and tag server-side so results survive refreshes;
 * ending one returns combined stats plus a comparison against the bot's detected setups.
 */
import { S } from './state.js';
import { emit, bus } from './store.js';
import { setErr, setStatus } from './ui.js';
import { postJson } from './config.js';
import { T } from './trading.js';
import { exitBlindDay } from './replay.js';

export const PRACTICE_TAGS = ['micro-pb', 'new-high', 'hod-break', 'vwap', 'dip-buy', 'abcd', 'fomo', 'chase'];

export const P = {
  session: null, // {id, startedAt}
  fillsPosted: 0,
  lastSummary: null,
};

function post(events) {
  if (!P.session || !events?.length) return;
  // keepalive: a fill right before a tab close must still reach the journal.
  fetch('/api/practice/event', {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, keepalive: true,
    body: JSON.stringify({ session: P.session.id, events }),
  }).catch(() => {});
}

export async function startPracticeSession() {
  if (P.session) return P.session;
  const { ok, status, data } = await postJson('/api/practice/start', {});
  if (!ok || !data?.session_id) { setErr(`Practice session failed to start: ${data?.detail ?? status}`); return null; }
  P.session = { id: data.session_id, startedAt: Date.now() };
  P.fillsPosted = 0;
  P.lastSummary = null;
  if (S.symbol && S.day) post([{ type: 'load', symbol: S.symbol, day: S.day, blind: S.blindMode }]);
  setStatus(`Practice session started (${P.session.id})`);
  emit('practice');
  return P.session;
}

export async function endPracticeSession() {
  if (!P.session) return null;
  const sid = P.session.id;
  setStatus('Ending practice session…');
  const { ok, status, data } = await postJson('/api/practice/end', { session: sid });
  if (!ok || !data) { setErr(`Practice end failed: ${data?.detail ?? status}`); return null; }
  P.session = null;
  P.lastSummary = data;
  setStatus(`Practice session ${sid} ended`);
  if (S.blindMode) await exitBlindDay(false); // the summary carries the reveal
  emit('practice');
  return data;
}

export function tagLastTrade(tag) {
  const t = String(tag || '').trim().slice(0, 40);
  if (!t) return;
  if (!P.session) { setErr('Start a practice session before tagging.'); return; }
  const last = T.fills[T.fills.length - 1];
  if (!last) { setErr('No fills to tag yet.'); return; }
  post([{ type: 'tag', ts_ns: Number(last.ts_ns), symbol: last.symbol, tag: t }]);
  setStatus(`Tagged last trade: ${t}`);
}

bus.on('fill', ({ fill }) => {
  if (!P.session) return;
  P.fillsPosted += 1;
  post([{
    type: 'fill', ts_ns: fill.ts_ns == null ? null : Number(fill.ts_ns), symbol: fill.symbol, side: fill.side,
    qty: fill.qty, price: fill.price, fee: fill.fee, realized: fill.realized, order_id: fill.orderId, blind: S.blindMode,
  }]);
  emit('practice');
});

bus.on('loaded', ({ symbol, day }) => post([{ type: 'load', symbol, day, blind: S.blindMode }]));
