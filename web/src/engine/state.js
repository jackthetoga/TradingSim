import { lsGet } from './config.js';

const last = lsGet('tsim-last-session', null);

/** Market + replay state shared by every engine module. Mutated in place; see store.js. */
export const S = {
  symbol: last?.symbol || 'MNTS',
  day: last?.day || '2026-01-05',
  time: last?.time || '09:30:00',
  speed: 1,

  book: { bids: [], asks: [], ts_event: null },
  lastTrade: null,
  sessionStats: { open: null, hi: null, lo: null, pcl: null },
  tape: [], // newest first: {id, ts, price, size, side: 'ask'|'bid'|'mid'}
  tapeSeq: 0,

  playheadNs: null, // authoritative "now", monotonic while streaming
  loadedStartNs: null,
  isPaused: true,
  loading: false,
  sessionBounds: null, // {key, startNs, endNs}

  blindMode: false,
  blindAlias: null,
};

export const nowNs = () => S.playheadNs ?? S.loadedStartNs ?? null;
export const tsString = () => `${S.day} ${S.time.length === 5 ? `${S.time}:00` : S.time}`;
export const bestBid = () => { const v = Number(S.book?.bids?.[0]?.[0]); return Number.isFinite(v) && v > 0 ? v : null; };
export const bestAsk = () => { const v = Number(S.book?.asks?.[0]?.[0]); return Number.isFinite(v) && v > 0 ? v : null; };
export const lastPx = () => { const v = Number(S.lastTrade?.price); return Number.isFinite(v) && v > 0 ? v : null; };

/** 'ask' = buyer lifted the offer, 'bid' = seller hit the bid. */
export function classifyTrade(price) {
  const bid = S.book.bids?.[0]?.[0];
  const ask = S.book.asks?.[0]?.[0];
  if (ask != null && price >= ask) return 'ask';
  if (bid != null && price <= bid) return 'bid';
  return 'mid';
}
