/**
 * Practice-workflow client logic: the daily max-loss lockout, the hide-P&L drill setting, and
 * the user's own fills rendered as chart markers next to the bot's.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTradingCore } from './helpers/load.mjs';

const S = 1_000_000_000;

// ---------------- daily max-loss lockout ----------------

function lockoutCore(settings, positions = []) {
  const sb = loadTradingCore(['_dailyLossLockout', '_dayRealizedTotal'], { settings });
  for (const [sym, pos] of positions) sb.positions.set(sym, pos);
  return sb;
}

test('no lockout while realized loss is inside the cap', () => {
  const sb = lockoutCore(
    { maxDailyLossEnabled: true, maxDailyLoss: 100 },
    [['AAA', { shares: 0, realized: -99.99 }]],
  );
  assert.equal(sb._dailyLossLockout('AAA', 'BUY', 100), null);
});

test('breaching the cap blocks new risk but never blocks getting flat', () => {
  const sb = lockoutCore(
    { maxDailyLossEnabled: true, maxDailyLoss: 100 },
    [['AAA', { shares: 100, realized: -150 }]],
  );
  // Adding risk: blocked in both directions.
  assert.match(sb._dailyLossLockout('AAA', 'BUY', 100), /daily max loss/);
  assert.match(sb._dailyLossLockout('BBB', 'BUY', 1), /daily max loss/);
  // Reducing the existing long: allowed, up to the held size.
  assert.equal(sb._dailyLossLockout('AAA', 'SELL', 100), null);
  assert.equal(sb._dailyLossLockout('AAA', 'SELL', 50), null);
  assert.match(sb._dailyLossLockout('AAA', 'SELL', 150), /daily max loss/); // would flip short
});

test('a locked-out short can still be covered', () => {
  const sb = lockoutCore(
    { maxDailyLossEnabled: true, maxDailyLoss: 100 },
    [['AAA', { shares: -200, realized: -120 }]],
  );
  assert.equal(sb._dailyLossLockout('AAA', 'BUY', 200), null);
  assert.match(sb._dailyLossLockout('AAA', 'BUY', 300), /daily max loss/); // would flip long
});

test('the lockout is inert when disabled', () => {
  const sb = lockoutCore(
    { maxDailyLossEnabled: false, maxDailyLoss: 100 },
    [['AAA', { shares: 0, realized: -5000 }]],
  );
  assert.equal(sb._dailyLossLockout('AAA', 'BUY', 100), null);
});

test('realized total sums across every symbol traded this sitting', () => {
  const sb = lockoutCore({}, [
    ['AAA', { shares: 0, realized: -80 }],
    ['BBB', { shares: 50, realized: -40 }],
  ]);
  assert.equal(sb._dayRealizedTotal(), -120);
  const locked = lockoutCore(
    { maxDailyLossEnabled: true, maxDailyLoss: 100 },
    [['AAA', { shares: 0, realized: -80 }], ['BBB', { shares: 0, realized: -40 }]],
  );
  assert.match(locked._dailyLossLockout('CCC', 'BUY', 1), /daily max loss/);
});

// ---------------- settings round-trip ----------------

test('the new practice settings survive normalization and reject junk', () => {
  const sb = loadTradingCore(['_normalizeSimSettings'], { consts: ['SIM_SETTINGS_DEFAULTS'] });
  const out = sb._normalizeSimSettings({
    version: 1, maxDailyLossEnabled: true, maxDailyLoss: 250, hidePnl: true,
  });
  assert.equal(out.maxDailyLossEnabled, true);
  assert.equal(out.maxDailyLoss, 250);
  assert.equal(out.hidePnl, true);

  const junk = sb._normalizeSimSettings({ version: 1, maxDailyLoss: -5, hidePnl: 'yes' });
  assert.equal(junk.maxDailyLoss, 100);   // negative rejected -> default
  assert.equal(junk.hidePnl, true);       // truthy coerced

  const defaults = sb._normalizeSimSettings(null);
  assert.equal(defaults.maxDailyLossEnabled, false);
  assert.equal(defaults.hidePnl, false);
});

// ---------------- my fills as chart markers ----------------

function markerCore({ myFills = [], showMine = true, botSession = null } = {}) {
  const sb = loadTradingCore(['_botMarkerTime', '_botMarkersFor', '_tvSecFromNs', 'tfNs'], {
    consts: ['TF_NS'],
  });
  sb.fills = myFills;
  sb.showMyTradeMarkers = showMine;
  sb.botSession = botSession;
  sb.botShowFills = true;
  sb.botShowRejects = false;
  return sb;
}

const chart = { id: 'chart-1', tf: '1m', candles: [] };

test('my fills draw as markers even with no bot run loaded', () => {
  const sb = markerCore({
    myFills: [{ ts_ns: 120 * S, side: 'BUY', qty: 100, price: 2.5 }],
  });
  const markers = sb._botMarkersFor(chart);
  assert.equal(markers.length, 1);
  assert.match(markers[0].text, /^ME BUY 100 @ 2\.50$/);
  assert.equal(markers[0].time, 120); // bucketed to the 1m bar open
});

test('my markers and bot markers interleave in ascending time order', () => {
  const sb = markerCore({
    myFills: [{ ts_ns: 300 * S, side: 'SELL', qty: 100, price: 3.1 }],
    botSession: { fills: [{ ts_ns: 60 * S, side: 'BUY', qty: 50, price: 3.0, tag: 'entry' }], candidates: [] },
  });
  const times = [...sb._botMarkersFor(chart).map((m) => m.time)];
  assert.deepEqual(times, [60, 300]);
});

test('the checkbox hides my markers without touching the bot overlay', () => {
  const sb = markerCore({
    myFills: [{ ts_ns: 300 * S, side: 'SELL', qty: 100, price: 3.1 }],
    showMine: false,
    botSession: { fills: [{ ts_ns: 60 * S, side: 'BUY', qty: 50, price: 3.0, tag: 'entry' }], candidates: [] },
  });
  const markers = sb._botMarkersFor(chart);
  assert.equal(markers.length, 1);
  assert.doesNotMatch(markers[0].text, /^ME /);
});

test('a fill with no timestamp yet does not produce a marker', () => {
  const sb = markerCore({ myFills: [{ ts_ns: null, side: 'BUY', qty: 1, price: 1 }] });
  assert.equal(sb._botMarkersFor(chart).length, 0);
});
