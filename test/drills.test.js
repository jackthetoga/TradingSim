/**
 * Skill-drill client logic: when the replay pauses for a checkpoint, which alerts are due, where
 * Skip Ahead lands, and what gets posted for grading.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTradingCore } from './helpers/load.mjs';

const S = 1_000_000_000;

function core() {
  return loadTradingCore([
    '_drillNextCheckpoint', '_drillDueAlerts', '_drillSkipTarget', '_drillCollectPlans', '_drillCollectFills',
  ]);
}

const view = {
  mode: 'quiz',
  start_ts_ns: 0,
  end_ts_ns: 600 * S,
  alerts: [{ id: 'a1', ts_ns: 50 * S, text: 'armed' }],
  checkpoints: [
    { id: 'cp1', ts_ns: 100 * S },
    { id: 'cp2', ts_ns: 300 * S },
  ],
};

test('checkpoints stop early enough to absorb stream overshoot, in order, never twice', () => {
  const sb = core();
  assert.equal(sb._drillNextCheckpoint(view, new Set(), 90 * S, 1), null);
  assert.equal(sb._drillNextCheckpoint(view, new Set(), 98.6 * S, 1).id, 'cp1');
  // At 10x the stream overshoots by seconds of replay, so the stop comes 6s early.
  assert.equal(sb._drillNextCheckpoint(view, new Set(), 94.5 * S, 10).id, 'cp1');
  assert.equal(sb._drillNextCheckpoint(view, new Set(), 93 * S, 10), null);
  // A done checkpoint is skipped; the next one only fires when its own time comes.
  assert.equal(sb._drillNextCheckpoint(view, new Set(['cp1']), 150 * S, 1), null);
  assert.equal(sb._drillNextCheckpoint(view, new Set(['cp1']), 300 * S, 1).id, 'cp2');
  assert.equal(sb._drillNextCheckpoint(view, new Set(['cp1', 'cp2']), 500 * S, 1), null);
});

test('alerts fire once their time is reached and only once', () => {
  const sb = core();
  assert.equal(sb._drillDueAlerts(view, new Set(), 49 * S).length, 0);
  assert.deepEqual(sb._drillDueAlerts(view, new Set(), 50 * S).map(a => a.id), ['a1']);
  assert.equal(sb._drillDueAlerts(view, new Set(['a1']), 60 * S).length, 0);
});

test('skip ahead lands before the next alert or pause and never rewinds', () => {
  const sb = core();
  assert.equal(sb._drillSkipTarget(view, new Set(), new Set(), 0), 20 * S);           // 30s before the alert
  assert.equal(sb._drillSkipTarget(view, new Set(), new Set(['a1']), 60 * S), 80 * S); // 20s before cp1
  // cp1 is 15s away: no skip, and certainly not on past it to cp2.
  assert.equal(sb._drillSkipTarget(view, new Set(), new Set(['a1']), 85 * S), null);
  assert.equal(sb._drillSkipTarget(view, new Set(['cp1']), new Set(['a1']), 120 * S), 280 * S);
  // A quiz with every checkpoint answered can skip to its end; a trade drill cannot.
  const done = new Set(['cp1', 'cp2']);
  assert.equal(sb._drillSkipTarget(view, done, new Set(['a1']), 400 * S), 595 * S);
  assert.equal(sb._drillSkipTarget({ ...view, mode: 'trade' }, done, new Set(['a1']), 400 * S), null);
});

test('a resting sell-stop on the drill symbol counts as a declared stop', () => {
  const sb = core();
  const plans = sb._drillCollectPlans(
    [{ ts_ns: 30 * S, stop: 4.9, target: 5.3 }],
    [
      { symbol: 'SIM-AB12', side: 'SELL', type: 'STOP', stopPx: 4.95, ts_intent_ns: 10 * S },
      { symbol: 'SIM-AB12', side: 'SELL', type: 'LMT', limitPx: 5.3, ts_intent_ns: 11 * S },  // not a stop
      { symbol: 'SIM-AB12', side: 'BUY', type: 'STOP', stopPx: 5.1, ts_intent_ns: 12 * S },   // a buy-stop entry
      { symbol: 'OTHER', side: 'SELL', type: 'STOP', stopPx: 1, ts_intent_ns: 13 * S },
    ],
    'sim-ab12',
  );
  assert.equal(plans.length, 2);
  assert.deepEqual(plans.map(p => p.ts_ns), [10 * S, 30 * S]);   // sorted by time
  assert.equal(plans[0].stop, 4.95);
  assert.equal(plans[0].source, 'order');
});

test('only the drill symbol\'s fills are posted, as plain numbers', () => {
  const sb = core();
  const out = sb._drillCollectFills([
    { symbol: 'SIM-AB12', ts_ns: 5 * S, side: 'BUY', qty: 500, price: 5.01, fee: 0.3, id: 'F1' },
    { symbol: 'XYZ', ts_ns: 6 * S, side: 'BUY', qty: 100, price: 2, fee: 0 },
    { symbol: 'SIM-AB12', ts_ns: 9 * S, side: 'SELL', qty: '500', price: '4.98' },
  ], 'SIM-AB12');
  assert.equal(out.length, 2);
  assert.equal(JSON.stringify(out[1]), JSON.stringify({ ts_ns: 9 * S, side: 'SELL', qty: 500, price: 4.98, fee: 0 }));
  assert.equal(out[0].id, undefined);
});
