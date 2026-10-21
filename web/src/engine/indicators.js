const sec = (ns) => Math.floor(Number(ns) / 1e9);

export function emaSeries(values, period) {
  const out = new Array(values.length).fill(null);
  const k = 2 / (period + 1);
  let prev = null;
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    if (!Number.isFinite(v)) { out[i] = prev; continue; }
    prev = prev == null ? v : v * k + prev * (1 - k);
    out[i] = prev;
  }
  return out;
}

export function smaPoints(candles, period) {
  const out = [];
  const win = [];
  let sum = 0;
  for (const c of candles) {
    const v = Number(c.c);
    win.push(v);
    if (Number.isFinite(v)) sum += v;
    if (win.length > period) { const old = win.shift(); if (Number.isFinite(old)) sum -= old; }
    if (win.length === period) out.push({ time: sec(c.t), value: sum / period });
  }
  return out;
}

export function emaPoints(candles, period) {
  const p = Math.max(2, Math.floor(Number(period || 9)));
  const em = emaSeries(candles.map((c) => Number(c.c)), p);
  const out = [];
  for (let i = 0; i < candles.length; i++) if (Number.isFinite(em[i])) out.push({ time: sec(candles[i].t), value: em[i] });
  return out;
}

/** Typical-price VWAP, cumulative over the loaded bars (period 0) or rolling N bars. */
export function vwapPoints(candles, period) {
  const out = [];
  let pv = 0, vv = 0;
  const q = [];
  for (const c of candles) {
    const v = Number(c.v ?? 0);
    const tp = (Number(c.h) + Number(c.l) + Number(c.c)) / 3;
    const pvi = Number.isFinite(tp) && Number.isFinite(v) ? tp * v : 0;
    const vi = Number.isFinite(v) ? v : 0;
    pv += pvi; vv += vi;
    if (period > 0) {
      q.push({ pv: pvi, v: vi });
      while (q.length > period) { const x = q.shift(); pv -= x.pv; vv -= x.v; }
    }
    const val = vv > 0 ? pv / vv : null;
    if (val != null && Number.isFinite(val)) out.push({ time: sec(c.t), value: val });
  }
  return out;
}

export function macdPoints(candles, fast, slow, signal, upColor, downColor) {
  const closes = candles.map((c) => Number(c.c));
  const eF = emaSeries(closes, fast);
  const eS = emaSeries(closes, slow);
  const mac = closes.map((_, i) => Number(eF[i]) - Number(eS[i]));
  const sig = emaSeries(mac, signal);
  const macPts = [], sigPts = [], histPts = [];
  for (let i = 0; i < candles.length; i++) {
    const time = sec(candles[i].t);
    const m = mac[i], s = sig[i], h = Number(m) - Number(s);
    if (Number.isFinite(m)) macPts.push({ time, value: m });
    if (Number.isFinite(s)) sigPts.push({ time, value: s });
    if (Number.isFinite(h)) histPts.push({ time, value: h, color: h >= 0 ? upColor : downColor });
  }
  return { macPts, sigPts, histPts };
}
