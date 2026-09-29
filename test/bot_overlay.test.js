/**
 * Bot overlay marker placement.
 *
 * A marker must carry the time of the BAR that contains the event, not the event's own time.
 * Bars are keyed by bucket open, so a fill at 08:41:05 tagged 08:41:05 matches no bar on a 1m
 * chart and Lightweight Charts snaps it forward -- every entry and exit drew one bar late, and
 * up to five minutes late on the 5m chart. That is invisible in any assertion about counts or
 * colours, so these tests pin the timestamps against the bucket the bars actually use.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTradingCore } from './helpers/load.mjs';

const S = 1_000_000_000;

// 2026-07-29 08:41:05 ET, the NCRA micropullback entry that exposed this.
const ENTRY_NS = 1785328865370807808;
const ENTRY_SEC = 1785328865;
const BAR_1M = 1785328860; // 08:41:00
const BAR_5M = 1785328800; // 08:40:00

function overlayCore({ fills = [], candidates = [], showFills = true, showRejects = false } = {}) {
  const sb = loadTradingCore(
    ['_botMarkerTime', '_botMarkersFor', '_tvSecFromNs', 'tfNs'],
    { consts: ['TF_NS'] },
  );
  sb.botSession = { fills, candidates, trades: [] };
  sb.botShowFills = showFills;
  sb.botShowRejects = showRejects;
  return sb;
}

const chart = (tf) => ({ id: 'chart-1', tf, candles: [] });
const fill = (ts_ns, side = 'BUY', qty = 100, price = 2.99, tag = 'entry') => ({
  ts_ns, side, qty, price, tag,
});

// ---------------- bucket alignment ----------------

test('a fill mid-bar is tagged with the bar open, not the fill time', () => {
  const sb = overlayCore();
  assert.equal(sb._botMarkerTime(chart('1m'), ENTRY_NS), BAR_1M);
  assert.notEqual(sb._botMarkerTime(chart('1m'), ENTRY_NS), ENTRY_SEC);
});

test('each timeframe floors to its own bucket', () => {
  const sb = overlayCore();
  assert.equal(sb._botMarkerTime(chart('1s'), ENTRY_NS), ENTRY_SEC);
  assert.equal(sb._botMarkerTime(chart('10s'), ENTRY_NS), 1785328860);
  assert.equal(sb._botMarkerTime(chart('1m'), ENTRY_NS), BAR_1M);
  assert.equal(sb._botMarkerTime(chart('5m'), ENTRY_NS), BAR_5M);
});

test('a marker time is never later than the event that produced it', () => {
  const sb = overlayCore();
  for (const tf of ['1s', '10s', '1m', '5m']) {
    assert.ok(
      sb._botMarkerTime(chart(tf), ENTRY_NS) <= ENTRY_SEC,
      `${tf} placed the marker after the fill`,
    );
  }
});

test('a fill exactly on a bucket boundary stays on that bar', () => {
  const sb = overlayCore();
  assert.equal(sb._botMarkerTime(chart('1m'), BAR_1M * S), BAR_1M);
});

// ---------------- markers handed to the chart ----------------

test('fill markers land on the bar that contains them', () => {
  const sb = overlayCore({ fills: [fill(ENTRY_NS)] });
  const markers = sb._botMarkersFor(chart('1m'));
  assert.equal(markers.length, 1);
  assert.equal(markers[0].time, BAR_1M);
  assert.match(markers[0].text, /BUY 100 @ 2\.99 entry/);
});

test('the same fill moves bars with the chart timeframe', () => {
  const sb = overlayCore({ fills: [fill(ENTRY_NS)] });
  assert.equal(sb._botMarkersFor(chart('1m'))[0].time, BAR_1M);
  assert.equal(sb._botMarkersFor(chart('5m'))[0].time, BAR_5M);
});

test('rejected setups are bucketed the same way as fills', () => {
  const sb = overlayCore({
    candidates: [{ ts_ns: ENTRY_NS, outcome: 'rejected', failed_gates: ['green_light'] }],
    showRejects: true,
  });
  const markers = sb._botMarkersFor(chart('1m'));
  assert.equal(markers.length, 1);
  assert.equal(markers[0].time, BAR_1M);
  assert.match(markers[0].text, /green_light/);
});

test('markers stay in ascending time order after bucketing', () => {
  // Several fills inside one bar plus one in the next: bucketing collapses ties, and
  // Lightweight Charts silently misbehaves if the list is not ascending.
  const sb = overlayCore({
    fills: [
      fill(ENTRY_NS),
      fill(ENTRY_NS + 5 * S, 'SELL', 200, 2.9, 'bailout'),
      fill(ENTRY_NS + 17 * S, 'BUY', 480, 3.0),
      fill((BAR_1M + 75) * S, 'SELL', 152, 3.88, 'target_2'),
    ],
  });
  // Spread into this realm's Array: the sandbox builds its own, and deepStrictEqual compares
  // prototypes.
  const times = [...sb._botMarkersFor(chart('1m')).map((m) => m.time)];
  assert.deepEqual(times, [BAR_1M, BAR_1M, BAR_1M, BAR_1M + 60]);
  for (let i = 1; i < times.length; i++) assert.ok(times[i] >= times[i - 1]);
});

test('an unparseable timestamp does not produce a NaN marker time', () => {
  const sb = overlayCore({ fills: [fill(undefined)] });
  const markers = sb._botMarkersFor(chart('1m'));
  assert.equal(markers.length, 1);
  assert.ok(Number.isFinite(markers[0].time));
});

// ---------------- run-wide review navigation ----------------

function reviewCore(items = [], mode = 'trade') {
  const sb = loadTradingCore([
    '_botReviewQueue',
    '_botReviewCurrent',
    '_botReviewSeekNs',
    '_botCandidateFactors',
  ]);
  sb.botReviewItems = items;
  sb.botReviewMode = mode;
  sb.botReviewIndex = 0;
  return sb;
}

test('review queues separate taken trades from near misses', () => {
  const items = [
    { candidate_id: 't1', item_type: 'trade' },
    { candidate_id: 'n1', item_type: 'near_miss' },
    { candidate_id: 't2', item_type: 'trade' },
  ];
  const sb = reviewCore(items);

  assert.deepEqual([...sb._botReviewQueue().map((x) => x.candidate_id)], ['t1', 't2']);
  sb.botReviewMode = 'near_miss';
  assert.deepEqual([...sb._botReviewQueue().map((x) => x.candidate_id)], ['n1']);
});

test('review current clamps navigation to queue boundaries', () => {
  const sb = reviewCore([
    { candidate_id: 't1', item_type: 'trade' },
    { candidate_id: 't2', item_type: 'trade' },
  ]);

  sb.botReviewIndex = -10;
  assert.equal(sb._botReviewCurrent().candidate_id, 't1');
  assert.equal(sb.botReviewIndex, 0);
  sb.botReviewIndex = 99;
  assert.equal(sb._botReviewCurrent().candidate_id, 't2');
  assert.equal(sb.botReviewIndex, 1);
});

test('review before and after use server-provided context timestamps', () => {
  const sb = reviewCore();
  const item = { before_ts_ns: 140 * S, after_ts_ns: 265.5 * S };

  assert.equal(sb._botReviewSeekNs(item, 'before'), 140 * S);
  assert.equal(sb._botReviewSeekNs(item, 'after'), 265.5 * S);
  assert.equal(sb._botReviewSeekNs(null, 'after'), null);
});

test('candidate factors prefer actual blockers and support old exports', () => {
  const sb = reviewCore();

  assert.deepEqual(
    [...sb._botCandidateFactors({
      outcome: 'rejected',
      failed_gates: ['raw-a', 'raw-b'],
      blocking_factors: ['actual-a'],
    })],
    ['actual-a'],
  );
  assert.deepEqual(
    [...sb._botCandidateFactors({ outcome: 'rejected', failed_gates: ['legacy'] })],
    ['legacy'],
  );
  assert.deepEqual(
    [...sb._botCandidateFactors({ outcome: 'emitted', failed_gates: ['waived'] })],
    [],
  );
});
