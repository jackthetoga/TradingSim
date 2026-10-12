import { test } from 'node:test';
import assert from 'node:assert/strict';
import { splitEtStamp, roundLmtPx, fmtPx, fmtUsd, fmtSize, nsToEt } from './time.js';
import { filterSessions } from './catalog.js';
import { normalizeSimSettings, SIM_SETTINGS_DEFAULTS } from './settings.js';
import { splitStatements, evalExpr } from './das.js';

test('splitEtStamp pads hours and defaults seconds', () => {
  assert.deepEqual(splitEtStamp('2026-01-05 9:30'), { day: '2026-01-05', time: '09:30:00' });
  assert.deepEqual(splitEtStamp('2026-01-05T09:30:15'), { day: '2026-01-05', time: '09:30:15' });
  assert.equal(splitEtStamp('nope'), null);
});

test('nsToEt renders the snapshot timestamp format in ET', () => {
  assert.equal(nsToEt(1767623400e9), '2026-01-05 09:30:00');
});

test('limit prices round to the venue tick', () => {
  assert.deepEqual(roundLmtPx(1.2345), { px: 1.23, dec: 2 });
  assert.deepEqual(roundLmtPx(0.12345), { px: 0.1235, dec: 4 });
  assert.equal(roundLmtPx('x'), null);
});

test('number formatting', () => {
  assert.equal(fmtPx(10.5), '10.50');
  assert.equal(fmtPx(0.5), '0.5000');
  assert.equal(fmtPx(null), '');
  assert.equal(fmtUsd(-3.5), '-$3.50');
  assert.equal(fmtUsd(3.5, { sign: true }), '+$3.50');
  assert.equal(fmtSize(15300), '15.3K');
  assert.equal(fmtSize(2500000), '2.5M');
});

test('filterSessions matches every term and sorts', () => {
  const items = [
    { symbol: 'AAA', day: '2026-01-02', ts: '2026-01-02 07:00:00', label: '' },
    { symbol: 'BBB', day: '2026-01-05', ts: '2026-01-05 07:00:00', label: '' },
    { symbol: 'AAA', day: '2026-01-05', ts: '2026-01-05 08:00:00', label: '' },
  ];
  assert.deepEqual(filterSessions(items, 'aaa 01-05', 'newest').map((x) => x.ts), ['2026-01-05 08:00:00']);
  assert.deepEqual(filterSessions(items, '', 'newest').map((x) => x.symbol), ['BBB', 'AAA', 'AAA']);
  assert.deepEqual(filterSessions(items, '', 'symbol').map((x) => x.day), ['2026-01-05', '2026-01-02', '2026-01-05']);
});

test('settings normalization rejects other versions and bad numbers', () => {
  assert.deepEqual(normalizeSimSettings({ version: 2, latencyMs: 5 }), SIM_SETTINGS_DEFAULTS);
  const s = normalizeSimSettings({ version: 1, latencyMs: 50, buyingPower: -1, hidePnl: 1 });
  assert.equal(s.latencyMs, 50);
  assert.equal(s.buyingPower, SIM_SETTINGS_DEFAULTS.buyingPower);
  assert.equal(s.hidePnl, true);
});

test('DAS statements split at top-level separators only', () => {
  assert.deepEqual(splitStatements('Price=Ask+0.05; Share=100;BUY'), ['Price=Ask+0.05', 'Share=100', 'BUY']);
  assert.deepEqual(splitStatements('SetVar(a, 1); SELL'), ['SetVar(a, 1)', 'SELL']);
});

test('DAS expressions respect precedence and unary minus', () => {
  const env = (n) => ({ ask: 10, bid: 9.9 })[String(n).toLowerCase()];
  assert.equal(evalExpr('ask+0.05*2', env), 10.1);
  assert.equal(evalExpr('-(ask-bid)', env), -(10 - 9.9));
});
