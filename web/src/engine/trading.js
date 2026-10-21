/**
 * Simulated execution, ported from the legacy frontend. Fills are made against the visible MBP-10
 * book and the actual tape, with routing latency, depth-limited sweeps, passive queue position,
 * fees, and risk gates re-checked at fill time. Every rule here is load-bearing; see the comments.
 */
import { S, nowNs, classifyTrade } from './state.js';
import { settings } from './settings.js';
import { emit, bus } from './store.js';
import { setErr, setStatus } from './ui.js';
import { tickFor } from './time.js';

export const T = {
  positions: new Map(), // symbol -> {shares, avgCost, realized, fees}
  orders: new Map(), // id -> order
  fills: [], // chronological
  orderSeq: 0,
  fillSeq: 0,
};

const up = (s) => String(s || '').toUpperCase();
const isLive = (o) => o && (o.status === 'open' || o.status === 'partial');

export function orderRemaining(o) {
  const q = Number(o?.qty ?? 0);
  const f = Number(o?.filledQty ?? 0);
  if (!Number.isFinite(q) || !Number.isFinite(f)) return 0;
  return Math.max(0, Math.floor(q - f));
}

/**
 * The type an order behaves as right now. `type` is immutable so a rewind can un-trigger a stop;
 * a triggered STOP acts as MKT and a triggered STOPLMT as LMT.
 */
export function effectiveType(o) {
  const t = up(o?.type);
  if (!o?.triggered) return t;
  if (t === 'STOP') return 'MKT';
  if (t === 'STOPLMT') return 'LMT';
  return t;
}

function samePx(a, b) {
  const x = Number(a), y = Number(b);
  if (!Number.isFinite(x) || !Number.isFinite(y)) return false;
  return Math.abs(x - y) < tickFor(y) / 2;
}

// ---------- settings accessors ----------
const latencyMs = () => { const v = Number(settings.latencyMs); return Number.isFinite(v) && v >= 0 ? v : 0; };
const latencyOn = () => !!settings.latencyEnabled && latencyMs() > 0;
const allowShorting = () => !!settings.allowShorting;
export const buyingPowerEnabled = () => !!settings.buyingPowerEnabled;
export const buyingPower = () => { const v = Number(settings.buyingPower); return Number.isFinite(v) && v >= 0 ? v : 0; };

export function dayRealizedTotal() {
  let tot = 0;
  for (const p of T.positions.values()) {
    const r = Number(p?.realized);
    if (Number.isFinite(r)) tot += r;
  }
  return tot;
}

/** Once realized P&L breaches the cap, only orders that reduce an existing position pass. */
export function dailyLossLockout(symbol, side, qty) {
  if (!settings.maxDailyLossEnabled) return null;
  const cap = Number(settings.maxDailyLoss);
  if (!Number.isFinite(cap) || cap <= 0) return null;
  const realized = dayRealizedTotal();
  if (realized > -cap) return null;
  const sh = Number(T.positions.get(up(symbol))?.shares ?? 0);
  const q = Math.floor(Number(qty));
  const reduces = up(side) === 'BUY' ? (sh < 0 && q <= -sh) : (sh > 0 && q <= sh);
  if (reduces) return null;
  return `daily max loss hit (realized ${realized.toFixed(2)} <= -${cap.toFixed(0)}); only closing orders allowed`;
}

/** Commission both sides; SEC Section 31 and FINRA TAF on sells. TAF cap applied per fill (conservative). */
export function feesForFill(side, qty, price) {
  if (!settings.feesEnabled) return 0;
  const q = Math.floor(Number(qty));
  const px = Number(price);
  if (!Number.isFinite(q) || q <= 0 || !Number.isFinite(px) || px <= 0) return 0;
  let fee = Math.max(q * Number(settings.commissionPerShare || 0), Number(settings.minCommission || 0));
  if (up(side) === 'SELL') {
    fee += q * px * Number(settings.secFeeRate || 0);
    fee += Math.min(q * Number(settings.tafPerShare || 0), Number(settings.tafMaxPerOrder || Infinity));
  }
  return Number.isFinite(fee) ? fee : 0;
}

// Latency gate: an order interacts with the market only once the playhead reaches intent + latency.
// When the replay is paused time cannot advance, so orders are immediately live.
function orderActivated(o) {
  const elig = Number(o?.eligibleAtNs);
  if (!Number.isFinite(elig)) return true;
  const ph = Number(S.playheadNs);
  if (!Number.isFinite(ph)) return true;
  return ph >= elig;
}

function eligibleAtNs(intentNs) {
  const t = Number(intentNs);
  if (!Number.isFinite(t)) return null;
  return (!S.isPaused && latencyOn()) ? t + Math.round(latencyMs() * 1e6) : t;
}

function wouldGoShort(symbol, side, qty, { countWorking = true, excludeOrderId = null } = {}) {
  const sym = up(symbol);
  const q = Math.floor(Number(qty));
  if (!sym || !Number.isFinite(q) || q <= 0 || up(side) !== 'SELL') return false;
  const sh = Number(T.positions.get(sym)?.shares ?? 0);
  if (!Number.isFinite(sh)) return true;
  let working = 0;
  if (countWorking) {
    for (const o of T.orders.values()) {
      if (!o || o.id === excludeOrderId || up(o.symbol) !== sym || up(o.side) !== 'SELL') continue;
      if (!isLive(o) || o.cancelledAtNs != null) continue;
      working += Math.max(0, orderRemaining(o));
    }
  }
  return sh - working - q < 0;
}

function currentAskPx() {
  const a = Number(S.book?.asks?.[0]?.[0]);
  if (Number.isFinite(a) && a > 0) return a;
  const l = Number(S.lastTrade?.price);
  if (Number.isFinite(l) && l > 0) return l;
  return null;
}

export function estimateBuyPx(orderType, limitPx, stopPx) {
  const t = up(orderType);
  if (t === 'LMT' || t === 'STOPLMT') {
    const lim = Number(limitPx);
    return Number.isFinite(lim) && lim > 0 ? lim : null;
  }
  if (t === 'STOP') {
    const stp = Number(stopPx);
    return Number.isFinite(stp) && stp > 0 ? stp : currentAskPx();
  }
  return currentAskPx();
}

export function openBuyNotional(sym, excludeOrderId) {
  const symbol = up(sym);
  if (!symbol) return 0;
  let sum = 0;
  for (const o of T.orders.values()) {
    if (!o || (excludeOrderId != null && o.id === excludeOrderId)) continue;
    if (up(o.symbol) !== symbol || !isLive(o) || o.cancelledAtNs != null || up(o.side) !== 'BUY') continue;
    const rem = orderRemaining(o);
    if (rem <= 0) continue;
    const px = estimateBuyPx(o.type, o.limitPx, o.stopPx);
    if (px == null) continue;
    sum += rem * px;
  }
  return Number.isFinite(sum) ? sum : 0;
}

export function longNotional(sym) {
  const sh = Number(T.positions.get(up(sym))?.shares ?? 0);
  if (!Number.isFinite(sh) || sh <= 0) return 0;
  const px = currentAskPx();
  return px == null ? 0 : sh * px;
}

function wouldExceedBuyingPower({ symbol, qty, type, limitPx, stopPx, excludeOrderId }) {
  if (!buyingPowerEnabled()) return { ok: true };
  const sym = up(symbol);
  const q = Math.floor(Number(qty));
  if (!sym || !Number.isFinite(q) || q <= 0) return { ok: true };
  const prev = Number(T.positions.get(sym)?.shares ?? 0);
  const deltaLong = Math.max(0, Math.max(0, prev + q) - Math.max(0, prev));
  if (deltaLong <= 0) return { ok: true }; // covering a short
  const px = estimateBuyPx(type, limitPx, stopPx);
  if (px == null) return { ok: false, reason: 'Buying power check needs a price (book/last or limit/stop)' };
  const total = longNotional(sym) + openBuyNotional(sym, excludeOrderId) + deltaLong * px;
  const bp = buyingPower();
  if (total > bp + 1e-9) return { ok: false, reason: `Buying power exceeded: est $${total.toFixed(2)} > limit $${bp.toFixed(2)}` };
  return { ok: true };
}

// ---------- positions ----------
function posGet(symbol) {
  const key = up(symbol);
  if (!T.positions.has(key)) T.positions.set(key, { shares: 0, avgCost: null, realized: 0, fees: 0 });
  return T.positions.get(key);
}

/** Fees go to realized P&L (not avgCost) so the cost basis stays a true price, as brokers report. */
function applyFillToPositions(fill) {
  const qty = Math.floor(Number(fill.qty));
  const px = Number(fill.price);
  const side = up(fill.side || 'BUY');
  if (!fill.symbol || !Number.isFinite(qty) || qty <= 0 || !Number.isFinite(px) || px <= 0) return { realized: null };
  const fee = Number.isFinite(Number(fill.fee)) ? Number(fill.fee) : 0;
  const pos = posGet(fill.symbol);
  const prevSh = Number(pos.shares || 0);
  const prevCost = pos.avgCost == null ? null : Number(pos.avgCost);
  const delta = side === 'BUY' ? qty : -qty;
  const nextSh = prevSh + delta;
  pos.fees = Number(pos.fees || 0) + fee;
  if (fee !== 0) pos.realized = Number(pos.realized || 0) - fee;

  let realized = 0;
  if (prevSh === 0 || prevCost == null || !Number.isFinite(prevCost)) {
    pos.shares = nextSh;
    pos.avgCost = nextSh === 0 ? null : px;
  } else if ((prevSh > 0 && delta > 0) || (prevSh < 0 && delta < 0)) {
    const aN = Math.abs(nextSh);
    pos.avgCost = aN > 0 ? (Math.abs(prevSh) * prevCost + Math.abs(delta) * px) / aN : null;
    pos.shares = nextSh;
  } else {
    const closeQty = Math.min(Math.abs(delta), Math.abs(prevSh));
    realized = closeQty * (px - prevCost) * (prevSh >= 0 ? 1 : -1);
    pos.realized = Number(pos.realized || 0) + realized;
    pos.shares = nextSh;
    if (nextSh === 0) pos.avgCost = null;
    else if ((prevSh > 0 && nextSh < 0) || (prevSh < 0 && nextSh > 0)) pos.avgCost = px;
    else pos.avgCost = prevCost;
  }
  return { realized: realized - fee, gross: realized, fee };
}

export function bestPxForMarket(side) {
  const bid = Number(S.book?.bids?.[0]?.[0]);
  const ask = Number(S.book?.asks?.[0]?.[0]);
  const l = Number(S.lastTrade?.price);
  const order = up(side) === 'BUY' ? [ask, l, bid] : [bid, l, ask];
  for (const v of order) if (Number.isFinite(v) && v > 0) return v;
  return null;
}

function canFillLimitNow(o) {
  const lim = Number(o.limitPx);
  if (!Number.isFinite(lim)) return null;
  const bid = Number(S.book?.bids?.[0]?.[0]);
  const ask = Number(S.book?.asks?.[0]?.[0]);
  if (up(o.side) === 'BUY') { if (Number.isFinite(ask) && ask > 0 && ask <= lim) return { price: ask }; }
  else if (Number.isFinite(bid) && bid > 0 && bid >= lim) return { price: bid };
  return null;
}

/** Last-line risk gate applied to every fill: orders that each passed alone can jointly breach. */
function permittedFillQty(o, price, qty) {
  const q = Math.floor(Number(qty));
  if (!Number.isFinite(q) || q <= 0) return 0;
  const side = up(o?.side);
  if (side === 'SELL' && !allowShorting()) {
    const sh = Math.max(0, Number(T.positions.get(up(o.symbol))?.shares ?? 0));
    return sh <= 0 ? 0 : Math.min(q, sh);
  }
  if (side === 'BUY') {
    const chk = wouldExceedBuyingPower({ symbol: o.symbol, qty: q, type: 'LMT', limitPx: price, excludeOrderId: o?.id });
    if (!chk.ok) return 0;
  }
  return q;
}

/** With shorting off, leftover working sells can only open a short once flat, so retire them. */
function cancelSellsOnceFlat(symbol, ts) {
  if (allowShorting()) return 0;
  const sym = up(symbol);
  if (Number(T.positions.get(sym)?.shares ?? 0) > 0) return 0;
  let n = 0;
  for (const o of T.orders.values()) {
    if (!o || up(o.symbol) !== sym || up(o.side) !== 'SELL' || !isLive(o)) continue;
    o.status = 'cancelled';
    o.cancelledAtNs = ts ?? S.playheadNs ?? null;
    n += 1;
  }
  return n;
}

/** Records a fill; returns the quantity actually filled (0 when the risk gate blocks it). */
function recordFill(o, price, fillQty, ts) {
  const px = Number(price);
  const qty = permittedFillQty(o, px, fillQty);
  if (!Number.isFinite(qty) || qty <= 0 || !Number.isFinite(px) || px <= 0) return 0;
  const fill = {
    id: `F${++T.fillSeq}`, orderId: o.id, ts_ns: ts, symbol: o.symbol, side: o.side, qty, price: px,
    type: effectiveType(o), fee: feesForFill(o.side, qty, px), realized: null,
  };
  const r = applyFillToPositions(fill);
  if (r && r.realized != null && Number.isFinite(r.realized)) fill.realized = r.realized;
  T.fills.push(fill);
  o.filledQty = Number(o.filledQty || 0) + qty;
  o.status = orderRemaining(o) === 0 ? 'filled' : 'partial';
  if (up(o.side) === 'SELL') {
    const n = cancelSellsOnceFlat(o.symbol, ts);
    if (n) setStatus(`Position flat; cancelled ${n} leftover SELL order${n === 1 ? '' : 's'}`);
  }
  emit('trading');
  bus.emit('fill', { order: o, fill });
  return qty;
}

function queueAheadAt(side, lim) {
  const levels = up(side) === 'BUY' ? (S.book?.bids || []) : (S.book?.asks || []);
  for (const lv of levels) {
    const px = Number(lv?.[0]);
    const sz = Math.floor(Number(lv?.[1] ?? 0));
    if (Number.isFinite(px) && Number.isFinite(sz) && sz > 0 && px === Number(lim)) return sz;
  }
  return 0;
}

function sweepAgainstBook(o, ts) {
  if (!isLive(o) || o.cancelledAtNs != null) return 0;
  let rem = orderRemaining(o);
  if (rem <= 0) return 0;
  const side = up(o.side);
  const type = effectiveType(o);
  const lim = type === 'LMT' ? Number(o.limitPx) : null;
  const levels = side === 'BUY' ? (S.book?.asks || []) : (S.book?.bids || []);
  let filled = 0;
  for (const lv of levels) {
    if (rem <= 0) break;
    const px = Number(lv?.[0]);
    const sz = Math.floor(Number(lv?.[1] ?? 0));
    if (!Number.isFinite(px) || px <= 0 || !Number.isFinite(sz) || sz <= 0) continue;
    if (type === 'LMT' && Number.isFinite(lim)) {
      if (side === 'BUY' && px > lim) break;
      if (side === 'SELL' && px < lim) break;
    }
    // An aggressor gets the full displayed size; the gate may trim it, so use what actually filled.
    const got = recordFill(o, px, Math.min(rem, sz), ts);
    if (got <= 0) break;
    rem -= got;
    filled += got;
  }

  // A market order that exhausts the visible book sweeps hidden liquidity at worse prices:
  // deterministic slippage scaling with how far size exceeds displayed depth, clamped to +/-5%.
  if (rem > 0 && type === 'MKT' && settings.slippageEnabled && levels.length > 0) {
    let visDepth = 0;
    for (const lv of levels) { const z = Math.floor(Number(lv?.[1] ?? 0)); if (z > 0) visDepth += z; }
    let basePx = Number(levels[levels.length - 1]?.[0]);
    if (!Number.isFinite(basePx) || basePx <= 0) basePx = bestPxForMarket(side);
    if (Number.isFinite(basePx) && basePx > 0) {
      const ticks = Number(settings.slippageTicks || 0) * Math.max(1, Math.ceil(rem / Math.max(1, visDepth)));
      const raw = basePx + (side === 'BUY' ? 1 : -1) * tickFor(basePx) * ticks;
      const got = recordFill(o, Math.min(basePx * 1.05, Math.max(basePx * 0.95, raw)), rem, ts);
      filled += got;
      rem -= got;
    }
  }
  return filled;
}

export function maybeTriggerStopsFromTrade(tr) {
  const ts = Number(tr?.ts_event);
  const px = Number(tr?.price);
  if (!Number.isFinite(ts) || !Number.isFinite(px) || px <= 0) return;
  const candidates = Array.from(T.orders.values())
    .filter((o) => {
      const t = up(o?.type);
      return (t === 'STOP' || t === 'STOPLMT') && !o.triggered && isLive(o) && o.cancelledAtNs == null
        && Number.isFinite(Number(o.stopPx));
    })
    .sort((a, b) => Number(a.ts_intent_ns ?? 0) - Number(b.ts_intent_ns ?? 0));

  for (const o of candidates) {
    const side = up(o.side);
    const stopPx = Number(o.stopPx);
    if (!(stopPx > 0)) continue;
    if (!(side === 'BUY' ? px >= stopPx : px <= stopPx)) continue;
    if (side === 'BUY') {
      const chk = wouldExceedBuyingPower({ symbol: o.symbol, qty: orderRemaining(o), type: o.type, limitPx: o.limitPx, stopPx: o.stopPx, excludeOrderId: o.id });
      if (!chk.ok) { o.status = 'rejected'; emit('trading'); setErr(`Rejected ${o.id}: ${chk.reason || 'buying power exceeded'}`); continue; }
    }
    if (!allowShorting() && side === 'SELL') {
      const held = Number(T.positions.get(up(o.symbol))?.shares ?? 0);
      if (!(held > 0)) { o.status = 'rejected'; emit('trading'); setErr(`Rejected ${o.id}: shorting disabled`); continue; }
    }
    // The latency clock starts at the trigger: a stop only exists as a live order once it fires.
    o.triggered = true;
    o.triggeredAtNs = ts;
    o.eligibleAtNs = eligibleAtNs(ts);
    emit('trading');
    if (!orderActivated(o)) continue;
    if (effectiveType(o) === 'MKT') {
      if (sweepAgainstBook(o, ts) === 0) {
        const mpx = bestPxForMarket(side);
        if (mpx != null) recordFill(o, mpx, orderRemaining(o), ts);
      }
      continue;
    }
    if (effectiveType(o) === 'LMT') {
      if (canFillLimitNow(o)) sweepAgainstBook(o, ts);
      else { o.queueAhead = queueAheadAt(side, Number(o.limitPx)); o.passive = true; }
    }
  }
}

export function maybeFillOrders() {
  const t = nowNs();
  for (const o of T.orders.values()) {
    if (!isLive(o) || o.cancelledAtNs != null || !orderActivated(o)) continue;
    const et = effectiveType(o);
    if (et === 'MKT') {
      if (sweepAgainstBook(o, t) === 0) {
        const px = bestPxForMarket(o.side);
        if (px != null) recordFill(o, px, orderRemaining(o), t);
      }
    } else if (et === 'LMT') {
      // A passive limit fills only from prints at/through its price, never by sweeping the book.
      if (o.passive) continue;
      if (canFillLimitNow(o)) sweepAgainstBook(o, t);
    }
  }
}

export function maybeFillFromTrade(tr) {
  const ts = Number(tr?.ts_event);
  const px = Number(tr?.price);
  const sz = Math.floor(Number(tr?.size ?? 0));
  if (!Number.isFinite(ts) || !Number.isFinite(px) || px <= 0 || !Number.isFinite(sz) || sz <= 0) return;
  const cls = classifyTrade(px);
  if (cls !== 'bid' && cls !== 'ask') return;
  const wantSide = cls === 'bid' ? 'BUY' : 'SELL';
  const candidates = Array.from(T.orders.values())
    .filter((o) => {
      if (!isLive(o) || o.cancelledAtNs != null || effectiveType(o) !== 'LMT' || !orderActivated(o)) return false;
      if (up(o.side) !== wantSide) return false;
      const lim = Number(o.limitPx);
      if (!Number.isFinite(lim)) return false;
      const through = up(o.side) === 'BUY' ? px <= lim : px >= lim;
      if (!through && !samePx(lim, px)) return false;
      return o.passive || canFillLimitNow(o) == null;
    })
    .sort((a, b) => Number(a.ts_intent_ns ?? 0) - Number(b.ts_intent_ns ?? 0));

  let vol = sz;
  for (const o of candidates) {
    if (vol <= 0) break;
    if (!isLive(o)) continue; // an earlier fill may have cancelled it
    const rem = orderRemaining(o);
    if (rem <= 0) continue;
    const qAhead = Math.max(0, Math.floor(Number(o.queueAhead || 0)));
    const consume = Math.min(qAhead, vol);
    o.queueAhead = qAhead - consume;
    vol -= consume;
    if (vol <= 0) continue;
    const q = Math.min(rem, vol);
    // A passive order never gets a better price than its limit; the queue absorbs the improvement.
    const lim = Number(o.limitPx);
    vol -= recordFill(o, Number.isFinite(lim) ? lim : px, q, ts);
  }
}

/** Places an order. Returns its id, or null with the reason reported through setErr. */
export function placeOrder({ symbol, side, type, qty, limitPx, stopPx, route, tif, display }) {
  const sym = up(String(symbol || '').trim());
  const s = up(side || 'BUY');
  const t = up(type || 'MKT');
  const q = Math.floor(Number(qty));
  const lim = limitPx == null || limitPx === '' ? null : Number(limitPx);
  const stp = stopPx == null || stopPx === '' ? null : Number(stopPx);
  const ts = nowNs();
  const fail = (m) => { setErr(`Order: ${m}`); return null; };
  if (!sym) return fail('missing symbol');
  if (s !== 'BUY' && s !== 'SELL') return fail('invalid side');
  if (!['MKT', 'LMT', 'STOP', 'STOPLMT'].includes(t)) return fail('invalid type');
  if (!Number.isFinite(q) || q <= 0) return fail('invalid qty');
  if ((t === 'LMT' || t === 'STOPLMT') && !(Number.isFinite(lim) && lim > 0)) return fail('invalid limit price');
  if ((t === 'STOP' || t === 'STOPLMT') && !(Number.isFinite(stp) && stp > 0)) return fail('invalid stop price');
  const lock = dailyLossLockout(sym, s, q);
  if (lock) return fail(lock);
  if (s === 'BUY') {
    const chk = wouldExceedBuyingPower({ symbol: sym, qty: q, type: t, limitPx: lim, stopPx: stp });
    if (!chk.ok) return fail(chk.reason || 'buying power exceeded');
  }
  // Only the held position limits a new sell; overlapping working sells are capped at fill time.
  if (!allowShorting() && s === 'SELL' && wouldGoShort(sym, 'SELL', q, { countWorking: false })) return fail('shorting disabled');

  const id = `O${++T.orderSeq}`;
  const isStop = t === 'STOP' || t === 'STOPLMT';
  const o = {
    id, ts_intent_ns: ts, eligibleAtNs: isStop ? null : eligibleAtNs(ts), symbol: sym, side: s, type: t, qty: q,
    stopPx: isStop ? stp : null, triggered: false, triggeredAtNs: null,
    limitPx: (t === 'LMT' || t === 'STOPLMT') ? lim : null,
    route: route || null, tif, display, status: 'open', filledQty: 0, cancelledAtNs: null, queueAhead: 0,
  };
  T.orders.set(id, o);
  emit('trading');

  if (isStop) {
    setStatus(`Accepted ${s} ${q} ${sym} ${t} (stop ${stp.toFixed(4)}${t === 'STOPLMT' ? `, limit ${lim.toFixed(4)}` : ''})`);
    return id;
  }
  if (t === 'MKT') {
    if (!orderActivated(o)) { setStatus(`Routing ${s} ${q} ${sym} MKT (~${latencyMs()}ms)…`); return id; }
    if (sweepAgainstBook(o, ts) === 0) {
      const px = bestPxForMarket(s);
      if (px == null) { o.status = 'rejected'; emit('trading'); return fail('no market price available (need book or last trade)'); }
      recordFill(o, px, orderRemaining(o), ts);
    }
    const rem = orderRemaining(o);
    setStatus(rem === 0 ? `Filled ${s} ${q} ${sym} MKT` : `Partially filled ${s} ${sym} MKT (rem ${rem})`);
    return id;
  }
  const ok = canFillLimitNow(o);
  if (ok && !orderActivated(o)) {
    setStatus(`Routing ${s} ${q} ${sym} LMT @ ${lim.toFixed(4)} (~${latencyMs()}ms)…`);
  } else if (ok) {
    sweepAgainstBook(o, ts);
    const rem = orderRemaining(o);
    setStatus(rem === 0 ? `Filled ${s} ${q} ${sym} LMT (limit ${lim.toFixed(4)})` : `Partially filled ${s} ${sym} LMT (rem ${rem}, limit ${lim.toFixed(4)})`);
  } else {
    o.queueAhead = queueAheadAt(s, lim);
    o.passive = true;
    setStatus(`Accepted ${s} ${q} ${sym} LMT @ ${lim.toFixed(4)} (resting; queue≈${o.queueAhead})`);
  }
  emit('trading');
  return id;
}

export function cancelOrder(orderId, ts) {
  const o = T.orders.get(orderId);
  if (!isLive(o)) return;
  o.status = 'cancelled';
  o.cancelledAtNs = ts ?? nowNs();
  emit('trading');
}

export function cancelAllOrders() {
  const t = nowNs();
  let n = 0;
  for (const o of T.orders.values()) if (isLive(o)) { cancelOrder(o.id, t); n++; }
  setStatus(n ? `Cancelled ${n} open order${n === 1 ? '' : 's'}` : 'No open orders');
}

export function flattenAll() {
  let did = 0;
  for (const [sym, p] of T.positions.entries()) {
    const sh = Number(p?.shares ?? 0);
    if (!Number.isFinite(sh) || sh === 0) continue;
    const side = sh > 0 ? 'SELL' : 'BUY';
    if (bestPxForMarket(side) == null) continue;
    placeOrder({ symbol: sym, side, type: 'MKT', qty: Math.abs(Math.floor(sh)), display: 0 });
    did += 1;
  }
  setStatus(did ? 'Flattened positions (best-effort)' : 'No positions to flatten (or no price feed)');
}

/** Prunes trading state to time `t` after a rewind: drops later fills/orders, un-triggers stops. */
export function resetTradingToTime(tsNs) {
  const t = tsNs == null ? null : Number(tsNs);
  if (t == null || !Number.isFinite(t)) return;
  T.fills = T.fills.filter((f) => Number(f.ts_ns) <= t);
  T.positions.clear();
  const byOrder = new Map();
  for (const f of T.fills) {
    if (!byOrder.has(f.orderId)) byOrder.set(f.orderId, []);
    byOrder.get(f.orderId).push(f);
  }
  for (const o of Array.from(T.orders.values())) {
    if (Number.isFinite(Number(o.ts_intent_ns)) && Number(o.ts_intent_ns) > t) { T.orders.delete(o.id); continue; }
    const filledQty = (byOrder.get(o.id) || []).reduce((a, x) => a + Number(x.qty || 0), 0);
    o.filledQty = filledQty;
    const isStop = up(o.type) === 'STOP' || up(o.type) === 'STOPLMT';
    if (o.triggered && Number.isFinite(Number(o.triggeredAtNs)) && Number(o.triggeredAtNs) > t) {
      o.triggered = false;
      o.triggeredAtNs = null;
      o.eligibleAtNs = null;
    }
    if (isStop && !o.triggered) o.eligibleAtNs = null;
    if (o.cancelledAtNs != null && Number(o.cancelledAtNs) <= t) o.status = 'cancelled';
    else if (o.status === 'rejected') o.cancelledAtNs = null; // terminal: never resurrect a rejection
    else {
      o.cancelledAtNs = null;
      o.status = filledQty >= Number(o.qty) ? 'filled' : (filledQty > 0 ? 'partial' : 'open');
    }
  }
  const sorted = T.fills.slice().sort((a, b) => Number(a.ts_ns) - Number(b.ts_ns));
  for (const f of sorted) {
    const r = applyFillToPositions(f);
    if (r && r.realized != null && Number.isFinite(r.realized)) f.realized = r.realized;
  }
  T.fills = sorted;
  emit('trading');
  bus.emit('trading-reset');
}

/** Mark price for open P&L: last print, else mid. Only known for the loaded symbol. */
export function markPx(symbol) {
  if (up(symbol) !== up(S.symbol)) return null;
  const l = Number(S.lastTrade?.price);
  if (Number.isFinite(l)) return l;
  const b = Number(S.book?.bids?.[0]?.[0]);
  const a = Number(S.book?.asks?.[0]?.[0]);
  if (Number.isFinite(b) && Number.isFinite(a)) return (a + b) / 2;
  return Number.isFinite(b) ? b : (Number.isFinite(a) ? a : null);
}

export const liveOrders = () => Array.from(T.orders.values()).filter(isLive)
  .sort((a, b) => Number(a.ts_intent_ns ?? 0) - Number(b.ts_intent_ns ?? 0));
