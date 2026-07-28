/**
 * Position, cost-basis and P&L arithmetic.
 *
 * This is the most safety-critical code in the project: every number the trader judges a strategy by
 * comes out of _applyFillToPositions. It is also pure, so it is cheap to pin down exactly.
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTradingCore } from './helpers/load.mjs';

const FNS = ['_posGet', '_applyFillToPositions', '_feesForFill', '_feesEnabled'];

/** Applies a sequence of fills and returns the resulting sandbox. */
function run(fillSpecs, opts = {}) {
  const sb = loadTradingCore(FNS, opts);
  for (const f of fillSpecs) {
    const fill = { symbol: 'AAA', ...f };
    if (fill.fee === undefined) fill.fee = sb._feesForFill(fill.side, fill.qty, fill.price);
    const r = sb._applyFillToPositions(fill);
    fill.realized = r.realized;
  }
  return sb;
}

const near = (a, b, eps = 1e-6) => assert.ok(Math.abs(a - b) < eps, `expected ${b}, got ${a}`);

test('opening a long sets shares and cost basis to the fill price', () => {
  const sb = run([{ side: 'BUY', qty: 100, price: 10 }], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, 100);
  near(p.avgCost, 10);
  near(p.realized, 0);
});

test('adding to a long produces a weighted-average cost basis', () => {
  const sb = run([
    { side: 'BUY', qty: 100, price: 10 },
    { side: 'BUY', qty: 300, price: 11 },
  ], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, 400);
  // (100*10 + 300*11) / 400 = 10.75
  near(p.avgCost, 10.75);
});

test('partial close realizes P&L on the closed portion and keeps the original basis', () => {
  const sb = run([
    { side: 'BUY', qty: 100, price: 10 },
    { side: 'SELL', qty: 40, price: 12 },
  ], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, 60);
  near(p.avgCost, 10, 1e-9);
  near(p.realized, 40 * 2);
});

test('full close flattens the position and clears the cost basis', () => {
  const sb = run([
    { side: 'BUY', qty: 100, price: 10 },
    { side: 'SELL', qty: 100, price: 9.5 },
  ], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, 0);
  assert.equal(p.avgCost, null);
  near(p.realized, -50);
});

test('flipping long to short in one order realizes only the closed shares and reopens at the fill price', () => {
  // Long 100 @ 10, sell 250 @ 12 => realize 100 shares of +2, left short 150 with basis 12.
  const sb = run([
    { side: 'BUY', qty: 100, price: 10 },
    { side: 'SELL', qty: 250, price: 12 },
  ], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, -150);
  near(p.avgCost, 12);
  near(p.realized, 200);
});

test('flipping short to long in one order behaves symmetrically', () => {
  const sb = run([
    { side: 'SELL', qty: 100, price: 10 },
    { side: 'BUY', qty: 250, price: 8 },
  ], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, 150);
  near(p.avgCost, 8);
  near(p.realized, 200); // short 100 from 10 covered at 8
});

test('covering a short at a lower price is a profit', () => {
  const sb = run([
    { side: 'SELL', qty: 200, price: 5 },
    { side: 'BUY', qty: 200, price: 4.5 },
  ], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, 0);
  near(p.realized, 100);
});

test('adding to a short averages the basis using absolute sizes', () => {
  const sb = run([
    { side: 'SELL', qty: 100, price: 10 },
    { side: 'SELL', qty: 100, price: 12 },
  ], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, -200);
  near(p.avgCost, 11);
});

test('a zero or negative quantity is rejected rather than corrupting the position', () => {
  const sb = loadTradingCore(FNS);
  for (const bad of [0, -5, NaN]) {
    const r = sb._applyFillToPositions({ symbol: 'AAA', side: 'BUY', qty: bad, price: 10, fee: 0 });
    assert.equal(r.realized, null);
  }
  assert.equal(sb.positions.size, 0);
});

test('a non-positive price is rejected', () => {
  const sb = loadTradingCore(FNS);
  const r = sb._applyFillToPositions({ symbol: 'AAA', side: 'BUY', qty: 100, price: 0, fee: 0 });
  assert.equal(r.realized, null);
  assert.equal(sb.positions.size, 0);
});

test('a flat position never divides by zero when closing exactly', () => {
  const sb = run([
    { side: 'BUY', qty: 50, price: 3 },
    { side: 'SELL', qty: 50, price: 3 },
    { side: 'BUY', qty: 50, price: 3 },
  ], { settings: { feesEnabled: false } });
  const p = sb.positions.get('AAA');
  assert.equal(p.shares, 50);
  assert.ok(Number.isFinite(p.avgCost));
});

// ---------------- Fees ----------------

test('commission is charged on both sides at the configured per-share rate', () => {
  const sb = loadTradingCore(FNS);
  // 1000 shares * $0.0006 = $0.60 on the buy.
  near(sb._feesForFill('BUY', 1000, 10), 0.6);
});

test('the sell side additionally carries the SEC fee and the FINRA TAF', () => {
  const sb = loadTradingCore(FNS);
  const q = 1000, px = 10;
  const expected = q * 0.0006 + q * px * 0.0000278 + q * 0.000166;
  near(sb._feesForFill('SELL', q, px), expected);
});

test('the TAF is capped per order', () => {
  const sb = loadTradingCore(FNS);
  // 10,000,000 shares * 0.000166 = $1660, far above the $8.30 cap.
  const fee = sb._feesForFill('SELL', 10_000_000, 1);
  const commission = 10_000_000 * 0.0006;
  const sec = 10_000_000 * 1 * 0.0000278;
  near(fee, commission + sec + 8.3);
});

test('fees are zero when disabled', () => {
  const sb = loadTradingCore(FNS, { settings: { feesEnabled: false } });
  assert.equal(sb._feesForFill('SELL', 1000, 10), 0);
});

test('a penny scalp is not profitable once real costs are applied', () => {
  // The regression this guards: without fees this showed +$10.00 and looked like a winning strategy.
  const sb = run([
    { side: 'BUY', qty: 1000, price: 10.0 },
    { side: 'SELL', qty: 1000, price: 10.01 },
  ]);
  const p = sb.positions.get('AAA');
  const gross = 10;
  assert.ok(p.realized < gross, 'realized P&L must be net of costs');
  near(p.fees, 0.6 + (0.6 + 1000 * 10.01 * 0.0000278 + 1000 * 0.000166));
  near(p.realized, gross - p.fees);
});

test('an opening fill still costs commission even though nothing is realized yet', () => {
  const sb = run([{ side: 'BUY', qty: 500, price: 4 }]);
  const p = sb.positions.get('AAA');
  near(p.fees, 500 * 0.0006);
  near(p.realized, -(500 * 0.0006));
});

test('reported per-fill realized is net of that fill and sums to the position total', () => {
  const sb = loadTradingCore(FNS);
  const specs = [
    { side: 'BUY', qty: 100, price: 10 },
    { side: 'SELL', qty: 100, price: 10.5 },
  ];
  let sum = 0;
  for (const f of specs) {
    const fill = { symbol: 'AAA', ...f };
    fill.fee = sb._feesForFill(fill.side, fill.qty, fill.price);
    sum += sb._applyFillToPositions(fill).realized;
  }
  near(sum, sb.positions.get('AAA').realized);
});
