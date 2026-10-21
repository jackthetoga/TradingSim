import { emit } from './store.js';
import { setErr } from './ui.js';

export const CAT = { items: [], state: 'loading', sort: 'newest' };

/** Every whitespace-separated term must match the symbol, day or label (case-insensitive). */
export function filterSessions(items, query, sort) {
  const terms = String(query || '').trim().toLowerCase().split(/\s+/).filter(Boolean);
  const out = (items || []).filter((it) => {
    const hay = `${it.symbol} ${it.day} ${it.label}`.toLowerCase();
    return terms.every((t) => hay.includes(t));
  });
  if (sort === 'symbol') out.sort((a, b) => a.symbol.localeCompare(b.symbol) || b.day.localeCompare(a.day));
  else out.sort((a, b) => b.day.localeCompare(a.day) || String(a.ts).localeCompare(String(b.ts)));
  return out;
}

export async function loadCatalog() {
  try {
    const resp = await fetch('/api/catalog');
    const data = await resp.json();
    if (!resp.ok) { CAT.state = 'error'; setErr(String(data?.detail || 'Failed to load catalog')); emit('catalog'); return; }
    const seen = new Map();
    for (const it of data?.items || []) {
      const symbol = String(it.symbol || '').trim();
      const day = String(it.day || '').trim();
      const id = `${symbol}__${day}__${Number(it.start_ts_ns ?? 0)}`;
      seen.set(id, { id, symbol, day, ts: String(it.start_et || '').trim(), label: String(it.label || '').trim() || `${symbol} ${day}` });
    }
    CAT.items = Array.from(seen.values());
    CAT.state = 'ready';
  } catch (e) {
    CAT.state = 'error';
    setErr(`Catalog error: ${e?.message ?? e}`);
  }
  emit('catalog');
}
