/**
 * The replay engine keeps its state in plain mutable objects (the hot path processes thousands of
 * events per second and must not allocate a React state update per event). Components subscribe
 * to named topics; `emit` bumps a topic's version and listeners are notified at most once a frame.
 */
import { useSyncExternalStore } from 'react';

const FRAME_FALLBACK_MS = 250;

/**
 * rAF with a timer backstop. rAF stops firing in background tabs and occluded windows while the
 * SSE stream keeps delivering, so a bare rAF would let the clock advance while book, tape, fills
 * and charts froze. Whichever fires first runs; the callback learns whether frames were starved.
 */
export function requestFrame(cb) {
  const h = { raf: 0, timer: 0, done: false };
  const run = (starved) => {
    if (h.done) return;
    h.done = true;
    if (h.raf) cancelAnimationFrame(h.raf);
    if (h.timer) clearTimeout(h.timer);
    cb(starved);
  };
  if (typeof requestAnimationFrame === 'function') h.raf = requestAnimationFrame(() => { h.raf = 0; run(false); });
  h.timer = setTimeout(() => { h.timer = 0; run(true); }, FRAME_FALLBACK_MS);
  return h;
}

export function cancelFrame(h) {
  if (!h) return;
  h.done = true;
  if (h.raf) cancelAnimationFrame(h.raf);
  if (h.timer) clearTimeout(h.timer);
}

const versions = new Map();
const listeners = new Set();
let notifyHandle = null;

export function emit(...topics) {
  for (const t of topics) versions.set(t, (versions.get(t) || 0) + 1);
  if (notifyHandle) return;
  notifyHandle = requestFrame(() => {
    notifyHandle = null;
    for (const l of Array.from(listeners)) l();
  });
}

function subscribe(cb) {
  listeners.add(cb);
  return () => listeners.delete(cb);
}

/** Re-renders the calling component whenever any of `topics` is emitted. */
export function useTopics(...topics) {
  const key = () => topics.map((t) => versions.get(t) || 0).join(':');
  return useSyncExternalStore(subscribe, key, key);
}

// A tiny synchronous event bus for engine-to-engine notifications (fills, loads).
const handlers = new Map();
export const bus = {
  on(evt, fn) {
    if (!handlers.has(evt)) handlers.set(evt, new Set());
    handlers.get(evt).add(fn);
    return () => handlers.get(evt)?.delete(fn);
  },
  emit(evt, payload) {
    for (const fn of Array.from(handlers.get(evt) || [])) {
      try { fn(payload); } catch (e) { console.error(`bus handler for ${evt} failed`, e); }
    }
  },
};
