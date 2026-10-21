import { S, nowNs } from './state.js';
import { emit, bus } from './store.js';

/** Headlines for the loaded day, revealed only once the playhead reaches their wire time. */
export const N = {
  items: [], // ascending
  revealed: 0,
  state: 'idle', // idle | loading | ready | blind | empty | error
  error: '',
  freshFrom: 0, // items at index >= this were revealed live (and get a highlight)
};

let token = 0;
let loadedKey = null;

export function safeHttpUrl(u) {
  const raw = String(u ?? '').trim();
  if (!raw) return null;
  try {
    const parsed = new URL(raw, window.location.origin);
    return parsed.protocol === 'http:' || parsed.protocol === 'https:' ? parsed.href : null;
  } catch { return null; }
}

export async function loadNews() {
  const my = ++token;
  N.items = [];
  N.revealed = 0;
  N.state = 'loading';
  emit('news');
  try {
    const resp = await fetch(`/api/news?symbol=${encodeURIComponent(S.symbol)}&day=${encodeURIComponent(S.day)}`);
    const data = await resp.json();
    if (my !== token) return;
    if (!resp.ok) { N.state = 'error'; N.error = String(data?.detail ?? 'failed'); emit('news'); return; }
    N.items = Array.isArray(data?.items) ? data.items : [];
    N.state = data?.blind ? 'blind' : (N.items.length ? 'ready' : 'empty');
    resetNewsToTime(nowNs());
  } catch (e) {
    if (my !== token) return;
    N.state = 'error';
    N.error = String(e?.message ?? e);
    emit('news');
  }
}

function reveal(ns) {
  if (ns == null || !N.items.length) return;
  let i = N.revealed;
  while (i < N.items.length && Number(N.items[i].ts_ns) <= Number(ns)) i++;
  if (i !== N.revealed) { N.revealed = i; emit('news'); }
}

/** After a rewind, a later headline must not stay on screen while the tape replays the morning. */
export function resetNewsToTime(ns) {
  N.revealed = 0;
  reveal(ns);
  N.freshFrom = N.revealed;
  emit('news');
}

bus.on('playhead', reveal);
bus.on('loaded', ({ symbol, day, ns }) => {
  const key = `${symbol}|${day}`;
  if (key !== loadedKey) { loadedKey = key; loadNews(); } else resetNewsToTime(ns);
});
