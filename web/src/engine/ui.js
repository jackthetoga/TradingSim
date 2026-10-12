import { emit } from './store.js';

/** Status line, error banner and toasts. */
export const UI = {
  status: '',
  err: '',
  toasts: [], // {id, text, sub, kind, key}
};

let toastSeq = 0;
const timers = new Map();
let lastErr = { msg: '', at: 0 };

export function setStatus(msg) {
  UI.status = String(msg || '');
  emit('ui');
}

export function setErr(msg) {
  const m = String(msg || '');
  UI.err = m;
  emit('ui');
  // A held-down hotkey that keeps failing gets one toast, not a stack.
  if (m && (m !== lastErr.msg || Date.now() - lastErr.at > 3000)) {
    lastErr = { msg: m, at: Date.now() };
    showToast(m, { kind: 'error', ttl: 6000 });
  }
}

export function dismissToast(id) {
  UI.toasts = UI.toasts.filter((t) => t.id !== id);
  clearTimeout(timers.get(id));
  timers.delete(id);
  emit('toasts');
}

/** Toasts sharing a `key` update in place (one per order as its partial fills arrive). */
export function showToast(text, { kind = 'info', sub = '', ttl = 4000, key = null } = {}) {
  let t = key ? UI.toasts.find((x) => x.key === key) : null;
  if (t) {
    Object.assign(t, { text, sub, kind });
    UI.toasts = [...UI.toasts];
  } else {
    t = { id: ++toastSeq, text, sub, kind, key };
    UI.toasts = [...UI.toasts, t].slice(-6);
  }
  clearTimeout(timers.get(t.id));
  const id = t.id;
  timers.set(id, setTimeout(() => dismissToast(id), ttl));
  emit('toasts');
  return id;
}

if (typeof window !== 'undefined') {
  window.addEventListener('error', (ev) => setErr(`JS error: ${ev?.message ?? ev}`));
  window.addEventListener('unhandledrejection', (ev) => setErr(`JS promise error: ${ev?.reason?.message ?? ev?.reason ?? ev}`));
}
