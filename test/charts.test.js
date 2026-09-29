/**
 * Chart state machine: rewinds, live-bucket tracking and stale-data handling.
 *
 * These cover the "charts don't update / charts disagree with the book and tape" class of bug. The
 * failures were all silent - no exception, just a chart quietly frozen at an earlier moment - so
 * each test asserts the observable state rather than that a call did not throw.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTradingCore } from './helpers/load.mjs';

const S = 1_000_000_000;

/** Loads the candle/trade routing functions with the globals they touch. */
function chartCore({ playheadNs = null } = {}) {
  const sb = loadTradingCore(
    ['updateChartFromTrade', '_upsertCandleRaw', 'upsertCandle', 'tfNs'],
    { consts: ['TF_NS'] },
  );
  sb.playheadNs = playheadNs;
  // upsertCandle coalesces redraws through these; the tests only care about the data model.
  sb._scheduleRedraw = () => {};
  sb.flushPendingCandles = () => {};
  return sb;
}

function makeChart(tf, candles = []) {
  return {
    id: 'chart-1',
    tf,
    candles: candles.slice(),
    liveBucket: null,
    pendingCandles: new Map(),
    _tvNeedsSetData: false,
  };
}

const bar = (t, o, h, l, c, v = 0) => ({ t, o, h, l, c, v });

// ---------------- live bucket tracking ----------------

test('a trade in a new bucket opens a new bar and becomes the live bucket', () => {
  const sb = chartCore();
  const ch = makeChart('1s', [bar(10 * S, 5, 5, 5, 5)]);
  sb.updateChartFromTrade(ch, 11 * S, 6, 100);
  assert.equal(ch.candles.length, 2);
  assert.equal(ch.liveBucket, 11 * S);
  assert.equal(ch.candles[1].c, 6);
  assert.equal(ch.candles[1].v, 100);
});

test('a trade inside the current bucket updates high, low, close and volume in place', () => {
  const sb = chartCore();
  const ch = makeChart('1m', [bar(60 * S, 5, 5, 5, 5, 10)]);
  sb.updateChartFromTrade(ch, 60 * S + 30, 7, 40);
  sb.updateChartFromTrade(ch, 60 * S + 40, 3, 50);
  assert.equal(ch.candles.length, 1);
  const b = ch.candles[0];
  assert.equal(b.h, 7);
  assert.equal(b.l, 3);
  assert.equal(b.c, 3);
  assert.equal(b.v, 100);
});

// ---------------- the rewind bug ----------------

test('a trade older than the newest bar does not hijack the live bucket', () => {
  // The regression: liveBucket was assigned before the ordering checks, so replaying a trade from
  // earlier in the session (a rewind, or a late print) pinned liveBucket to an already-closed bar.
  const sb = chartCore();
  const ch = makeChart('1s', [bar(10 * S, 5, 5, 5, 5), bar(20 * S, 6, 6, 6, 6)]);
  ch.liveBucket = 20 * S;

  sb.updateChartFromTrade(ch, 12 * S, 99, 500);

  assert.equal(ch.liveBucket, 20 * S, 'live bucket must stay on the newest bar');
  assert.equal(ch.candles.length, 2, 'no bar inserted in the past');
  assert.equal(ch.candles[1].c, 6, 'newest bar untouched by the stale print');
});

test('a hijacked live bucket would permanently discard incoming candles', () => {
  // This is why the above matters: upsertCandle refuses to apply a candle at liveBucket, so a
  // liveBucket stuck in the past silently dropped every bar the server sent for that bucket and
  // the chart stopped moving while the book and tape carried on.
  const sb = chartCore({ playheadNs: 100 * S });
  const ch = makeChart('1s', [bar(10 * S, 5, 5, 5, 5), bar(20 * S, 6, 6, 6, 6)]);
  ch.liveBucket = 20 * S;

  sb.updateChartFromTrade(ch, 12 * S, 99, 500); // stale print, must not move liveBucket
  sb.upsertCandle(ch, bar(12 * S, 1, 2, 0.5, 1.5, 10)); // closed bar for that older bucket

  const applied = ch.candles.find((c) => c.t === 12 * S);
  assert.ok(applied, 'closed bar for an older bucket must still be applied');
  assert.equal(applied.c, 1.5);
});

test('rewinding to an earlier bucket after a reload tracks the new bucket', () => {
  // After loadChartSnapshot resets the series to the rewound time, the first trade at the new
  // (earlier) time is the newest bar there is, so it legitimately becomes the live bucket.
  const sb = chartCore();
  const ch = makeChart('1s', []); // reset by the reload
  sb.updateChartFromTrade(ch, 12 * S, 4, 100);
  assert.equal(ch.liveBucket, 12 * S);
  assert.equal(ch.candles.length, 1);
});

// ---------------- no-lookahead invariant ----------------

test('a bar that has not closed yet is buffered, not drawn', () => {
  const sb = chartCore({ playheadNs: 65 * S });
  const ch = makeChart('1m', []);
  sb.upsertCandle(ch, bar(60 * S, 1, 2, 0.5, 1.5)); // closes at 120s, playhead is 65s
  assert.equal(ch.candles.length, 0, 'in-progress bar must not reach the series');
  assert.equal(ch.pendingCandles.size, 1);
});

test('a bar that has closed is applied immediately', () => {
  const sb = chartCore({ playheadNs: 130 * S });
  const ch = makeChart('1m', []);
  sb.upsertCandle(ch, bar(60 * S, 1, 2, 0.5, 1.5));
  assert.equal(ch.candles.length, 1);
  assert.equal(ch.pendingCandles.size, 0);
});

// ---------------- ordering invariant ----------------

test('out-of-order bars are inserted in time order, never appended blindly', () => {
  // Lightweight Charts throws if the series is not ascending by time, which surfaced as an opaque
  // chart error rather than anything pointing at the real cause.
  const sb = chartCore();
  const ch = makeChart('1s', []);
  for (const t of [30, 10, 50, 20, 40]) sb._upsertCandleRaw(ch, bar(t * S, 1, 1, 1, 1));
  const times = ch.candles.map((c) => c.t / S);
  assert.deepEqual(times, [10, 20, 30, 40, 50]);
});

// ---------------- series alignment invariant ----------------

/**
 * Series on one chart share a time scale. If the volume series carries a timestamp the candlestick
 * series does not, Lightweight Charts fills the gap with a whitespace point and then throws
 * "Value is null" out of its paint pass when the bar colorer dereferences it - with none of our
 * code on the stack. So the two converters must accept and reject exactly the same bars.
 */
function seriesCore() {
  return loadTradingCore([
    '_tvRenderableBars', '_tvCandleFromInternal', '_tvVolFromInternal', '_tvSecFromNs', '_tvNum',
  ]);
}

const badBars = [
  ['null close', { t: 10 * S, o: 1, h: 2, l: 0.5, c: null }],
  ['undefined open', { t: 11 * S, o: undefined, h: 2, l: 0.5, c: 1 }],
  ['NaN high', { t: 12 * S, o: 1, h: NaN, l: 0.5, c: 1 }],
  ['string low', { t: 13 * S, o: 1, h: 2, l: 'x', c: 1 }],
  ['missing OHLC entirely', { t: 14 * S }],
];

for (const [label, bar_] of badBars) {
  test(`a bar with ${label} is rejected by the candle and volume converters alike`, () => {
    const sb = seriesCore();
    assert.equal(sb._tvCandleFromInternal(bar_), null, 'candle point must be dropped');
    assert.equal(sb._tvVolFromInternal(bar_), null, 'volume point must be dropped in lockstep');
  });
}

test('candle and volume series cover exactly the same timestamps', () => {
  const sb = seriesCore();
  const chart = {
    candles: [
      bar(10 * S, 1, 2, 0.5, 1.5, 100),
      { t: 20 * S, o: 1, h: 2, l: 0.5, c: null, v: 50 }, // unrenderable
      bar(30 * S, 2, 3, 1.5, 2.5, 200),
    ],
  };
  const bars = sb._tvRenderableBars(chart);
  const candleTimes = bars.map(sb._tvCandleFromInternal).filter(Boolean).map((x) => x.time);
  const volTimes = bars.map(sb._tvVolFromInternal).filter(Boolean).map((x) => x.time);
  assert.deepEqual(volTimes, candleTimes, 'a divergence here becomes a paint-time crash');
  assert.equal(candleTimes.length, 2, 'the unrenderable bar is excluded from both');
});

test('a fully valid bar still produces both a candle and a volume point', () => {
  const sb = seriesCore();
  const b = bar(10 * S, 1, 2, 0.5, 1.5, 100);
  const c = sb._tvCandleFromInternal(b);
  const v = sb._tvVolFromInternal(b);
  assert.ok(c && v);
  assert.equal(c.time, v.time);
  assert.equal(v.value, 100);
});

test('re-sending a bar replaces it instead of duplicating it', () => {
  const sb = chartCore();
  const ch = makeChart('1s', []);
  sb._upsertCandleRaw(ch, bar(10 * S, 1, 1, 1, 1, 5));
  sb._upsertCandleRaw(ch, bar(20 * S, 2, 2, 2, 2, 5));
  sb._upsertCandleRaw(ch, bar(10 * S, 9, 9, 9, 9, 99)); // corrected bar for an existing time
  assert.equal(ch.candles.length, 2);
  assert.equal(ch.candles[0].c, 9);
  assert.equal(ch.candles[0].v, 99);
});

// ---------------- series catch-up (hidden tab / burst) ----------------

/**
 * Loads the Lightweight Charts bridge with a recording stand-in for the series.
 *
 * `update()` only ever appended the newest bar. That is enough while one redraw runs per new bar,
 * but with the tab hidden rAF is frozen while the stream keeps running, so several bars pile up in
 * chart.candles between redraws and every one but the last silently never reached the series. The
 * chart then showed a hole with the EMA (rebuilt from chart.candles) running straight through it.
 */
function bridgeCore() {
  const sb = loadTradingCore([
    'tvSetData', 'tvUpdateLast', '_tvRenderableBars', '_tvCandleFromInternal', '_tvVolFromInternal',
    '_tvSecFromNs', '_tvNum',
  ]);
  sb.botSession = null;
  sb.setErr = (m) => { sb._err = m; };
  sb.fmtPx = (x) => String(x);
  sb.nsToEt = () => '1970-01-01 00:00:00';
  return sb;
}

function recordingSeries() {
  const s = { updates: [], data: null };
  s.update = (p) => {
    const last = s.updates.length ? s.updates[s.updates.length - 1].time : null;
    if (last != null && p.time < last) throw new Error('Cannot update oldest data');
    s.updates.push(p);
  };
  s.setData = (d) => { s.data = d.slice(); s.updates = []; };
  return s;
}

function bridgeChart(candles, { range = { from: 0, to: 10 } } = {}) {
  const ts = {
    visible: range,
    fitCalls: 0,
    getVisibleLogicalRange() { return this.visible; },
    setVisibleLogicalRange(r) { this.visible = r; },
    fitContent() { this.fitCalls++; },
  };
  return {
    id: 'chart-1',
    tf: '1m',
    candles: candles.slice(),
    candleSeries: recordingSeries(),
    volSeries: recordingSeries(),
    tv: { timeScale: () => ts },
    _ts: ts,
    hudEl: { textContent: '' },
    _fitNext: false,
    _tvSeriesFirstT: null,
    _tvSeriesLastT: null,
  };
}

test('every bar appended since the last redraw reaches the series, not just the newest', () => {
  const sb = bridgeCore();
  const ch = bridgeChart([bar(60 * S, 1, 1, 1, 1, 10)]);
  sb.tvSetData(ch);
  assert.equal(ch._tvSeriesLastT, 60 * S);

  // Tab hidden: four new one-minute buckets open before a redraw gets to run.
  for (const m of [2, 3, 4, 5]) ch.candles.push(bar(m * 60 * S, m, m, m, m, m));
  sb.tvUpdateLast(ch);

  // The bar the series already held is re-pushed too (it may have changed in place), then every
  // bar after it in order -- no hole between the pre-hide bar and the newest.
  const times = ch.candleSeries.updates.map((u) => u.time);
  assert.deepEqual(times, [60, 120, 180, 240, 300]);
  assert.deepEqual(ch.volSeries.updates.map((u) => u.value), [10, 2, 3, 4, 5]);
  assert.equal(ch._tvSeriesLastT, 300 * S);
});

test('an in-place change to the newest bar is pushed as a single update', () => {
  const sb = bridgeCore();
  const ch = bridgeChart([bar(60 * S, 1, 1, 1, 1, 10), bar(120 * S, 2, 2, 2, 2, 5)]);
  sb.tvSetData(ch);
  ch.candles[1].c = 3; ch.candles[1].h = 3; ch.candles[1].v = 8; // a trade inside the live bucket
  sb.tvUpdateLast(ch);
  assert.equal(ch.candleSeries.updates.length, 1);
  assert.equal(ch.candleSeries.updates[0].time, 120);
  assert.equal(ch.candleSeries.updates[0].close, 3);
  assert.equal(ch.volSeries.updates[0].value, 8);
});

test('a never-populated series is bootstrapped with setData instead of update', () => {
  const sb = bridgeCore();
  const ch = bridgeChart([bar(60 * S, 1, 1, 1, 1), bar(120 * S, 2, 2, 2, 2)]);
  sb.tvUpdateLast(ch);
  assert.ok(ch.candleSeries.data, 'setData must have been used');
  assert.equal(ch.candleSeries.data.length, 2);
  assert.equal(ch.candleSeries.updates.length, 0);
  assert.equal(ch._tvSeriesLastT, 120 * S);
});

test('unrenderable bars in the tail are skipped without breaking the catch-up', () => {
  const sb = bridgeCore();
  const ch = bridgeChart([bar(60 * S, 1, 1, 1, 1)]);
  sb.tvSetData(ch);
  ch.candles.push({ t: 120 * S, o: 1, h: 1, l: 1, c: null }); // no close yet
  ch.candles.push(bar(180 * S, 3, 3, 3, 3));
  sb.tvUpdateLast(ch);
  assert.deepEqual(ch.candleSeries.updates.map((u) => u.time), [60, 180]);
  assert.equal(ch._err, undefined, 'must not surface a chart error');
});

// ---------------- view preservation across setData ----------------

test('bars appended live do not count as prepended history when the view is restored', () => {
  // The prepend detection compared bar counts. Bars appended via update() also grow the count, so
  // the next setData (a pending-candle flush, a mid-series insert) shoved the view forward by that
  // many bars -- the chart visibly lurched ahead of where the user had scrolled.
  const sb = bridgeCore();
  const ch = bridgeChart([bar(60 * S, 1, 1, 1, 1)], { range: { from: -5, to: 5 } });
  sb.tvSetData(ch);
  for (const m of [2, 3, 4]) ch.candles.push(bar(m * 60 * S, m, m, m, m));
  sb.tvUpdateLast(ch);

  ch._ts.visible = { from: 1, to: 11 }; // what the user is looking at right now
  sb.tvSetData(ch);
  assert.deepEqual(ch._ts.visible, { from: 1, to: 11 }, 'view must not shift for appended bars');
});

test('prepended history shifts the view by exactly the number of older bars', () => {
  const sb = bridgeCore();
  const ch = bridgeChart([bar(600 * S, 1, 1, 1, 1), bar(660 * S, 1, 1, 1, 1)], { range: { from: 0, to: 2 } });
  sb.tvSetData(ch);
  ch.candles = [bar(420 * S, 1, 1, 1, 1), bar(480 * S, 1, 1, 1, 1), bar(540 * S, 1, 1, 1, 1), ...ch.candles];
  sb.tvSetData(ch);
  // (field-wise: the range object is created inside the vm realm, so deepEqual would compare prototypes)
  assert.equal(ch._ts.visible.from, 3, 'the same bars stay on screen');
  assert.equal(ch._ts.visible.to, 5);
  assert.equal(ch._tvSeriesFirstT, 420 * S);
});
