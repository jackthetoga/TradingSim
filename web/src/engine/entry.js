import { S, bestBid, bestAsk, lastPx } from './state.js';
import { emit } from './store.js';
import { UI, setErr } from './ui.js';
import { placeOrder } from './trading.js';
import { roundLmtPx } from './time.js';
import { lsGet, lsSet } from './config.js';

/** Order-entry ticket. Shared state so hotkey scripts can read and write its fields. */
export const E = {
  type: 'LMT',
  shares: lsGet('tsim-entry-shares', 100),
  lmt: '',
  stop: '',
  route: '',
  display: 0,
  msg: '',
  msgOk: false,
};

export function setEntry(patch) {
  Object.assign(E, patch);
  if (patch.shares != null) lsSet('tsim-entry-shares', E.shares);
  emit('entry');
}

export function roundLmtField() {
  const raw = String(E.lmt ?? '').trim();
  if (!raw) return;
  const r = roundLmtPx(raw);
  if (r) E.lmt = Number(r.px).toFixed(r.dec);
}

export function setLmtFrom(which) {
  const b = bestBid(), a = bestAsk();
  const v = which === 'bid' ? b : which === 'ask' ? a : which === 'mid' ? (b != null && a != null ? (a + b) / 2 : null) : lastPx();
  if (v == null) return;
  E.lmt = String(v);
  roundLmtField();
  emit('entry');
}

export const needsLmt = (t = E.type) => t === 'LMT' || t === 'STOPLMT';
export const needsStop = (t = E.type) => t === 'STOP' || t === 'STOPLMT';

export function sendEntry(side) {
  const fail = (m) => { setEntry({ msg: m, msgOk: false }); setErr(`Entry: ${m}`); return null; };
  const shares = Number(E.shares || 0);
  if (E.type === 'LMT' || E.type === 'STOPLMT') roundLmtField();
  const lmt = E.lmt !== '' ? Number(E.lmt) : null;
  const stop = E.stop !== '' ? Number(E.stop) : null;
  if (!S.symbol) return fail('missing symbol');
  if (!Number.isFinite(shares) || shares <= 0) return fail('invalid share size');
  if (needsLmt() && !Number.isFinite(lmt)) return fail('limit price required');
  if (needsStop() && !Number.isFinite(stop)) return fail('stop trigger required');
  const before = UI.err;
  const id = placeOrder({
    symbol: S.symbol, side, type: E.type, qty: Math.floor(shares),
    limitPx: needsLmt() ? lmt : null, stopPx: needsStop() ? stop : null,
    route: String(E.route || '').trim() || null, display: Number(E.display || 0),
  });
  if (id == null) {
    setEntry({ msg: UI.err && UI.err !== before ? UI.err.replace(/^Order: /, '') : 'rejected', msgOk: false });
  } else {
    setEntry({ msg: `${side} ${Math.floor(shares)} ${S.symbol} ${E.type} sent (${id})`, msgOk: true });
  }
  return id;
}
