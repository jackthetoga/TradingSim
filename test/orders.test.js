/**
 * Order lifecycle, tick handling and risk gates.
 *
 * Each test here corresponds to a defect found in review; the assertions describe the behaviour the
 * simulator must keep, not the behaviour it happened to have.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTradingCore } from './helpers/load.mjs';

const near = (a, b, eps = 1e-9) => assert.ok(Math.abs(a - b) < eps, `expected ${b}, got ${a}`);

// ---------------- Tick size ----------------

test('sub-dollar prices use a 1/100-cent tick, dollar-and-up use a cent', () => {
  const sb = loadTradingCore(['_tickFor']);
  assert.equal(sb._tickFor(0.45), 0.0001);
  assert.equal(sb._tickFor(0.9999), 0.0001);
  assert.equal(sb._tickFor(1), 0.01);
  assert.equal(sb._tickFor(12.34), 0.01);
});

test('limit rounding matches the tick size, so a sub-dollar limit stays tradable', () => {
  // The regression: rounding sub-dollar prices to 3 decimals turned 0.4567 into 0.457, a price that
  // can never match a print, so the order rested forever.
  const sb = loadTradingCore(['_roundTo', '_roundLmtPx', '_tickFor']);
  const r = sb._roundLmtPx(0.4567);
  assert.equal(r.dec, 4);
  near(r.px, 0.4567);
  assert.equal(sb._roundLmtPx(12.345).dec, 2);
  near(sb._roundLmtPx(12.344).px, 12.34);
});

test('rounding a half-cent price does not fall victim to float representation', () => {
  const sb = loadTradingCore(['_roundTo']);
  near(sb._roundTo(1.005, 2), 1.01);
  near(sb._roundTo(2.675, 2), 2.68);
});

test('prices within half a tick compare equal', () => {
  const sb = loadTradingCore(['_samePx', '_tickFor']);
  assert.equal(sb._samePx(0.4567, 0.4567), true);
  assert.equal(sb._samePx(0.4567, 0.45671), true);   // float noise
  assert.equal(sb._samePx(0.4567, 0.4570), false);   // a genuine tick apart
  assert.equal(sb._samePx(10.0, 10.001), true);
  assert.equal(sb._samePx(10.0, 10.02), false);
  assert.equal(sb._samePx(NaN, 10), false);
});

// ---------------- Effective order type ----------------

test('an untriggered stop is not tradable as a market order', () => {
  const sb = loadTradingCore(['_effectiveType']);
  assert.equal(sb._effectiveType({ type: 'STOP', triggered: false }), 'STOP');
  assert.equal(sb._effectiveType({ type: 'STOPLMT', triggered: false }), 'STOPLMT');
});

test('a triggered stop behaves as MKT and a triggered stop-limit as LMT', () => {
  const sb = loadTradingCore(['_effectiveType']);
  assert.equal(sb._effectiveType({ type: 'STOP', triggered: true }), 'MKT');
  assert.equal(sb._effectiveType({ type: 'STOPLMT', triggered: true }), 'LMT');
});

test('order.type is never mutated, so a trigger can be undone on rewind', () => {
  // The regression: trigger overwrote o.type, destroying the information needed to un-trigger it,
  // so a rewound stop stayed a live market order and filled at a time it had never fired.
  const sb = loadTradingCore(['_effectiveType']);
  const o = { type: 'STOP', triggered: true };
  assert.equal(sb._effectiveType(o), 'MKT');
  assert.equal(o.type, 'STOP', 'the declared type must survive triggering');
  o.triggered = false;
  assert.equal(sb._effectiveType(o), 'STOP');
});

test('plain market and limit orders are unaffected by the triggered flag', () => {
  const sb = loadTradingCore(['_effectiveType']);
  assert.equal(sb._effectiveType({ type: 'MKT', triggered: true }), 'MKT');
  assert.equal(sb._effectiveType({ type: 'LMT', triggered: false }), 'LMT');
});

// ---------------- Shorting gate ----------------

const SHORT_FNS = ['_wouldGoShort', '_orderRemaining'];

function withPosition(shares, workingSells = []) {
  const sb = loadTradingCore(SHORT_FNS);
  sb.positions.set('AAA', { shares, avgCost: 10, realized: 0, fees: 0 });
  workingSells.forEach((qty, i) => {
    sb.orders.set(`O${i}`, {
      id: `O${i}`, symbol: 'AAA', side: 'SELL', qty, filledQty: 0,
      status: 'open', cancelledAtNs: null,
    });
  });
  return sb;
}

test('selling more than the position held would go short', () => {
  const sb = withPosition(100);
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 150), true);
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 100), false);
});

test('working sell orders count against the position', () => {
  // The regression: each of N sells passed individually against the current position, then all
  // rested and all filled, taking the account short with shorting disabled.
  const sb = withPosition(100, [100, 100, 100, 100]);
  assert.equal(
    sb._wouldGoShort('AAA', 'SELL', 100), true,
    'a fifth sell of 100 against a 100-share position with 400 already working must be refused',
  );
});

test('the order being re-checked is excluded so it is not counted twice', () => {
  const sb = withPosition(100, [100]);
  // Without the exclusion, re-checking O0 counts its own 100 shares and wrongly refuses it.
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 100, { excludeOrderId: 'O0' }), false);
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 100), true);
});

test('cancelled and filled sell orders do not count as working', () => {
  const sb = withPosition(100);
  sb.orders.set('X', { id: 'X', symbol: 'AAA', side: 'SELL', qty: 100, filledQty: 0, status: 'cancelled', cancelledAtNs: 1 });
  sb.orders.set('Y', { id: 'Y', symbol: 'AAA', side: 'SELL', qty: 100, filledQty: 100, status: 'filled', cancelledAtNs: null });
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 100), false);
});

test('sell orders in another symbol are irrelevant', () => {
  const sb = withPosition(100);
  sb.orders.set('Z', { id: 'Z', symbol: 'BBB', side: 'SELL', qty: 500, filledQty: 0, status: 'open', cancelledAtNs: null });
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 100), false);
});

test('a buy can never go short', () => {
  const sb = withPosition(-100);
  assert.equal(sb._wouldGoShort('AAA', 'BUY', 1000), false);
});

test('placement ignores working sells, so a full-size exit is accepted while a partial exit rests', () => {
  // The regression: long 325 with a SELL 142 resting, "sell all" (325) was refused as a short.
  const sb = withPosition(325, [142]);
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 325, { countWorking: false }), false);
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 326, { countWorking: false }), true);
});

test('over-committed sells can never fill past the shares held', () => {
  const sb = loadTradingCore(['_permittedFillQty', '_allowShorting']);
  sb.positions.set('AAA', { shares: 100, avgCost: 10, realized: 0, fees: 0 });
  assert.equal(sb._permittedFillQty({ symbol: 'AAA', side: 'SELL' }, 10, 325), 100);
  sb.positions.get('AAA').shares = 0;
  assert.equal(sb._permittedFillQty({ symbol: 'AAA', side: 'SELL' }, 10, 50), 0);
});

test('once flat, leftover working sells are cancelled; while still long they stay', () => {
  const sb = loadTradingCore(['_cancelSellsOnceFlat', '_allowShorting']);
  sb.positions.set('AAA', { shares: 50, avgCost: 10, realized: 0, fees: 0 });
  sb.orders.set('S1', { id: 'S1', symbol: 'AAA', side: 'SELL', qty: 142, filledQty: 0, status: 'open', cancelledAtNs: null });
  sb.orders.set('B1', { id: 'B1', symbol: 'AAA', side: 'BUY', qty: 10, filledQty: 0, status: 'open', cancelledAtNs: null });
  sb.orders.set('X1', { id: 'X1', symbol: 'BBB', side: 'SELL', qty: 10, filledQty: 0, status: 'open', cancelledAtNs: null });
  assert.equal(sb._cancelSellsOnceFlat('AAA', 5), 0);
  assert.equal(sb.orders.get('S1').status, 'open');

  sb.positions.get('AAA').shares = 0;
  assert.equal(sb._cancelSellsOnceFlat('AAA', 7), 1);
  assert.equal(sb.orders.get('S1').status, 'cancelled');
  assert.equal(sb.orders.get('S1').cancelledAtNs, 7, 'stamped so a rewind before the fill restores it');
  assert.equal(sb.orders.get('B1').status, 'open');
  assert.equal(sb.orders.get('X1').status, 'open');
});

test('partially filled sells only count their remaining quantity', () => {
  const sb = withPosition(100);
  sb.orders.set('P', { id: 'P', symbol: 'AAA', side: 'SELL', qty: 100, filledQty: 60, status: 'partial', cancelledAtNs: null });
  // 40 remaining + a new 60 exactly exhausts the 100 held.
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 60), false);
  assert.equal(sb._wouldGoShort('AAA', 'SELL', 61), true);
});
