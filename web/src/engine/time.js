export const ET = 'America/New_York';

const DTF_FULL = new Intl.DateTimeFormat('en-CA', {
  timeZone: ET,
  year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit',
  hour12: false,
});
const DTF_HMS = new Intl.DateTimeFormat('en-US', {
  timeZone: ET, hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
});
const DTF_HM = new Intl.DateTimeFormat('en-US', {
  timeZone: ET, hour: '2-digit', minute: '2-digit', hour12: false,
});

/** "YYYY-MM-DD HH:MM:SS" in ET, the format /api/snapshot accepts. */
export function nsToEt(ns) {
  return String(DTF_FULL.format(new Date(Math.floor(Number(ns) / 1e6)))).replace(', ', ' ');
}

export function nsToEtHms(ns) {
  return String(DTF_HMS.format(new Date(Math.floor(Number(ns) / 1e6))));
}

export function secToEtLabel(sec, withSeconds) {
  const d = new Date(Number(sec) * 1000);
  return String((withSeconds ? DTF_HMS : DTF_HM).format(d));
}

/** Splits "YYYY-MM-DD HH:MM[:SS]" into {day, time:"HH:MM:SS"}; null if unparseable. */
export function splitEtStamp(v) {
  const m = String(v || '').trim().match(/^(\d{4}-\d{2}-\d{2})(?:[ T](\d{1,2}):(\d{2})(?::(\d{2}))?)?/);
  if (!m) return null;
  const hh = String(m[2] ?? '0').padStart(2, '0');
  return { day: m[1], time: `${hh}:${m[3] ?? '00'}:${m[4] ?? '00'}` };
}

export const TF_NS = { '1s': 1e9, '10s': 10e9, '1m': 60e9, '5m': 300e9 };
export const TIMEFRAMES = Object.keys(TF_NS);
export const tfNs = (tf) => TF_NS[tf] || 1e9;

export function fmtPx(p) {
  if (p === null || p === undefined || !Number.isFinite(Number(p))) return '';
  return Number(p).toFixed(Number(p) < 1 ? 4 : 2);
}

/** Fixed four decimals, for places where columns must align. */
export function fmtPx4(p) {
  if (p === null || p === undefined || !Number.isFinite(Number(p))) return '';
  return Number(p).toFixed(4);
}

export function fmtUsd(v, { sign = false } = {}) {
  const n = Number(v);
  if (!Number.isFinite(n)) return '—';
  const s = Math.abs(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  if (n < 0) return `-$${s}`;
  return `${sign && n > 0 ? '+' : ''}$${s}`;
}

export function fmtSize(v) {
  const n = Number(v);
  if (!Number.isFinite(n)) return '';
  if (n >= 1e6) return `${(n / 1e6).toFixed(n >= 1e7 ? 0 : 1)}M`;
  if (n >= 1e4) return `${(n / 1e3).toFixed(n >= 1e5 ? 0 : 1)}K`;
  return n.toLocaleString('en-US');
}

function roundTo(x, decimals) {
  const f = Math.pow(10, Math.max(0, Math.floor(Number(decimals || 0))));
  const v = Number(x);
  if (!Number.isFinite(v)) return v;
  // Scale before nudging: EPSILON is the spacing near 1.0, far below a scaled price's error.
  return Math.round(v * f * (1 + Number.EPSILON)) / f;
}

/** Venue minimum increment: cents at/above $1, 1/100c below. Must agree with tickFor(). */
export function roundLmtPx(px) {
  const p = Number(px);
  if (!Number.isFinite(p)) return null;
  const dec = p < 1 ? 4 : 2;
  return { px: roundTo(p, dec), dec };
}

export function tickFor(px) { return Number(px) >= 1 ? 0.01 : 0.0001; }
