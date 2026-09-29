/**
 * Frame scheduling when requestAnimationFrame is starved.
 *
 * rAF stops firing whenever the browser decides the page is not worth painting: a background tab,
 * a minimised or occluded window, a webview scrolled off screen. The SSE stream keeps delivering
 * through all of that and candle messages keep advancing the clock, so every job that hung off a
 * bare rAF -- the replay queue flush, chart redraws, the trading tables -- sat still while the time
 * moved on, then replayed a multi-minute backlog in one go when the page was shown again (the
 * "clock kept going but the chart didn't, then it jumped" bug).
 *
 * `document.hidden` is not a reliable signal for this (an occluded window reports "visible"), so
 * the fix does not gate on it: _requestFrame arms a rAF AND a timer and lets whichever fires first
 * run the job. These tests drive both mechanisms with fakes so the hand-off is checked directly.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTradingCore } from './helpers/load.mjs';

/** Fake rAF / timer primitives that record what was armed and let the test fire them. */
function fakeScheduling(sb) {
  const st = { rafs: new Map(), timers: new Map(), nextId: 1 };
  sb.requestAnimationFrame = (cb) => { const id = st.nextId++; st.rafs.set(id, cb); return id; };
  sb.cancelAnimationFrame = (id) => { st.rafs.delete(id); };
  sb.setTimeout = (cb, ms) => { const id = st.nextId++; st.timers.set(id, { cb, ms }); return id; };
  sb.clearTimeout = (id) => { st.timers.delete(id); };
  st.fireTimers = () => { const cbs = [...st.timers.values()]; st.timers.clear(); cbs.forEach((t) => t.cb()); };
  st.fireRafs = () => { const cbs = [...st.rafs.values()]; st.rafs.clear(); cbs.forEach((cb) => cb()); };
  return st;
}

function frameCore(extra = []) {
  const sb = loadTradingCore(['_requestFrame', '_cancelFrame', ...extra], { consts: ['FRAME_FALLBACK_MS'] });
  const st = fakeScheduling(sb);
  return { sb, st };
}

// ---------------- _requestFrame ----------------

test('on a healthy page the rAF runs the job and the backstop timer is cleared', () => {
  const { sb, st } = frameCore();
  const calls = [];
  sb._requestFrame((starved) => calls.push(starved));
  assert.equal(st.rafs.size, 1);
  assert.equal(st.timers.size, 1);
  st.fireRafs();
  assert.deepEqual(calls, [false]);
  assert.equal(st.timers.size, 0, 'the timer must not fire the job a second time');
});

test('when rAF is starved the timer runs the job and reports it as starved', () => {
  const { sb, st } = frameCore();
  const calls = [];
  sb._requestFrame((starved) => calls.push(starved));
  st.fireTimers(); // the rAF never comes
  assert.deepEqual(calls, [true]);
  assert.equal(st.rafs.size, 0, 'the dead rAF must be cancelled so it cannot run on refocus');
});

test('the job runs exactly once even if both mechanisms fire', () => {
  const { sb, st } = frameCore();
  let n = 0;
  sb._requestFrame(() => n++);
  const raf = [...st.rafs.values()][0];
  const timer = [...st.timers.values()][0];
  timer.cb(); // timer wins ...
  raf();      // ... and a late rAF callback (would only happen in a broken fake) must be inert
  assert.equal(n, 1);
});

test('the backstop is short enough that a starved page stays close to live', () => {
  const { sb, st } = frameCore();
  sb._requestFrame(() => {});
  const { ms } = [...st.timers.values()][0];
  assert.ok(ms >= 50, 'must not race a healthy 60 Hz frame');
  assert.ok(ms <= 1000, 'must be no slower than the browser\'s own hidden-tab timer clamp');
});

test('_cancelFrame disarms both mechanisms', () => {
  const { sb, st } = frameCore();
  let n = 0;
  const h = sb._requestFrame(() => n++);
  sb._cancelFrame(h);
  st.fireRafs();
  st.fireTimers();
  assert.equal(n, 0);
  assert.equal(st.rafs.size + st.timers.size, 0);
});

// ---------------- the replay queue on top of it ----------------

function replayCore() {
  const { sb, st } = frameCore(['_scheduleReplayFlush']);
  sb._replayFlush = null;
  sb.flushes = [];
  sb._flushReplay = (starved) => { sb.flushes.push(starved); };
  return { sb, st };
}

test('the replay queue keeps draining while rAF is frozen (the original bug)', () => {
  const { sb, st } = replayCore();
  sb._scheduleReplayFlush();
  for (let i = 0; i < 5; i++) sb._scheduleReplayFlush(); // events keep arriving; coalesced
  assert.equal(st.timers.size, 1);

  st.fireTimers(); // frames are starved; only the timer comes back
  assert.deepEqual(sb.flushes, [true], 'the flush ran, and knows it may take a bigger batch');
  assert.equal(sb._replayFlush, null, 'handle released so the next event can schedule again');

  sb._scheduleReplayFlush();
  assert.equal(st.timers.size, 1, 'and the next one arms again rather than being refused');
});

test('a visible page flushes on the frame and never falls through to the timer', () => {
  const { sb, st } = replayCore();
  sb._scheduleReplayFlush();
  st.fireRafs();
  assert.deepEqual(sb.flushes, [false]);
  assert.equal(st.timers.size, 0);
});

// ---------------- chart redraws on top of it ----------------

test('a chart redraw still reaches the series when frames are starved', () => {
  const { sb, st } = frameCore(['_scheduleRedraw']);
  sb.draws = 0;
  sb.drawChart = () => { sb.draws++; };
  const ch = { _redraw: null };
  sb._scheduleRedraw(ch);
  sb._scheduleRedraw(ch); // coalesced
  assert.equal(st.rafs.size, 1);
  st.fireTimers();
  assert.equal(sb.draws, 1);
  assert.equal(ch._redraw, null);
  assert.equal(st.rafs.size, 0);
});
