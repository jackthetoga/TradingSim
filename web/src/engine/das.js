/** DAS-like order scripts, e.g. `lmtprice = ask+.01; shares=100; BUY`. Evaluated client-side. */
import { lsGet, lsSet } from './config.js';

const GLOBAL_VARS_KEY = 'sim-global-vars-v1';
let globals = lsGet(GLOBAL_VARS_KEY, {}) || {};

function normName(name) {
  const s = String(name || '').trim();
  const n = s.startsWith('$') ? s.slice(1) : s;
  if (!n) throw new Error('Global var name is required');
  return n.toLowerCase();
}
export const getGlobalVar = (n) => globals[normName(n)];
export function setGlobalVar(n, v) { globals[normName(n)] = v; lsSet(GLOBAL_VARS_KEY, globals); }
export function delGlobalVar(n) { delete globals[normName(n)]; lsSet(GLOBAL_VARS_KEY, globals); }

export function splitStatements(src) {
  const out = [];
  let buf = '';
  let depth = 0;
  for (const ch of String(src || '')) {
    if (ch === '(') depth += 1;
    if (ch === ')') depth = Math.max(0, depth - 1);
    if ((ch === ';' || ch === ',') && depth === 0) { if (buf.trim()) out.push(buf.trim()); buf = ''; continue; }
    buf += ch;
  }
  if (buf.trim()) out.push(buf.trim());
  return out;
}

function tokenize(src) {
  const s = String(src || '');
  const toks = [];
  let i = 0;
  while (i < s.length) {
    const c = s[i];
    if (/\s/.test(c)) { i++; continue; }
    if (c === '(' || c === ')') { toks.push({ k: c, v: c }); i++; continue; }
    if ('+-*/'.includes(c)) { toks.push({ k: 'op', v: c }); i++; continue; }
    if (/\d/.test(c) || (c === '.' && /\d/.test(s[i + 1] || ''))) {
      let j = i;
      while (j < s.length && /[\d.]/.test(s[j])) j++;
      const v = Number(s.slice(i, j));
      if (!Number.isFinite(v)) throw new Error(`Invalid number: ${s.slice(i, j)}`);
      toks.push({ k: 'num', v });
      i = j;
      continue;
    }
    if (/[A-Za-z_$]/.test(c)) {
      let j = i + 1;
      while (j < s.length && /[A-Za-z0-9_$]/.test(s[j])) j++;
      toks.push({ k: 'id', v: s.slice(i, j) });
      i = j;
      continue;
    }
    throw new Error(`Unexpected character in expression: '${c}'`);
  }
  return toks;
}

/** Shunting-yard over + - * / with unary minus; identifiers resolve through envGet. */
export function evalExpr(expr, envGet) {
  const out = [], ops = [];
  const prec = { 'u+': 3, 'u-': 3, '*': 2, '/': 2, '+': 1, '-': 1 };
  let prev = null;
  for (const t of tokenize(expr)) {
    if (t.k === 'num' || t.k === 'id') { out.push(t); prev = t; continue; }
    if (t.k === '(') { ops.push(t); prev = t; continue; }
    if (t.k === ')') {
      while (ops.length && ops[ops.length - 1].k !== '(') out.push(ops.pop());
      if (!ops.length) throw new Error('Mismatched parentheses');
      ops.pop();
      prev = t;
      continue;
    }
    let op = t.v;
    if ((!prev || prev.k === 'op' || prev.k === '(') && (op === '+' || op === '-')) op = op === '+' ? 'u+' : 'u-';
    while (ops.length && ops[ops.length - 1].k !== '(' && (prec[ops[ops.length - 1].v] ?? 0) >= (prec[op] ?? 0)) out.push(ops.pop());
    ops.push({ k: 'op', v: op });
    prev = t;
  }
  while (ops.length) { const top = ops.pop(); if (top.k === '(') throw new Error('Mismatched parentheses'); out.push(top); }
  const st = [];
  for (const t of out) {
    if (t.k === 'num') { st.push(t.v); continue; }
    if (t.k === 'id') {
      const v = envGet(String(t.v).toLowerCase());
      if (!Number.isFinite(Number(v))) throw new Error(`Variable '${t.v}' is not numeric`);
      st.push(Number(v));
      continue;
    }
    if (t.v === 'u+' || t.v === 'u-') { const a = st.pop(); if (!Number.isFinite(a)) throw new Error('Bad unary operand'); st.push(t.v === 'u-' ? -a : a); continue; }
    const b = st.pop(), a = st.pop();
    if (!Number.isFinite(a) || !Number.isFinite(b)) throw new Error('Bad operands');
    st.push(t.v === '+' ? a + b : t.v === '-' ? a - b : t.v === '*' ? a * b : a / b);
  }
  if (st.length !== 1) throw new Error('Invalid expression');
  return st[0];
}

const unquote = (s) => { const q = String(s).trim().match(/^["']([\s\S]*)["']$/); return q ? q[1] : null; };

function splitArgs(raw) {
  const args = [];
  let buf = '', depth = 0;
  for (const ch of raw) {
    if (ch === '(') depth += 1;
    if (ch === ')') depth = Math.max(0, depth - 1);
    if (ch === ',' && depth === 0) { args.push(buf.trim()); buf = ''; continue; }
    buf += ch;
  }
  if (buf.trim()) args.push(buf.trim());
  return args;
}

/**
 * Runs a script against `env` ({get, set}) and `actions` ({buy, sell, cancelAll}).
 * Read-only market variables are frozen at the start so `ask` means the ask when the key was hit.
 */
export function runDasScript(src, env, actions) {
  for (const raw of splitStatements(src)) {
    const s = raw.trim();
    if (!s) continue;
    const u = s.toUpperCase();
    if (u === 'BUY') { actions.buy(); continue; }
    if (u === 'SELL') { actions.sell(); continue; }
    if (u === 'CANCELALL' || u === 'CANCEL_ALL' || u === 'CANCELALLORDERS') { actions.cancelAll(); continue; }
    const call = s.match(/^(SETVAR|DELVAR)\s*\(([\s\S]*)\)\s*$/i);
    if (call) {
      const args = splitArgs(call[2]);
      const name = (x) => unquote(x) ?? String(x).trim();
      if (call[1].toUpperCase() === 'DELVAR') {
        if (args.length !== 1) throw new Error('DelVar(name) expects 1 argument');
        delGlobalVar(name(args[0]));
      } else {
        if (args.length !== 2) throw new Error('SetVar(name, value) expects 2 arguments');
        const q = unquote(args[1]);
        setGlobalVar(name(args[0]), q ?? evalExpr(args[1], env.get));
      }
      continue;
    }
    const eq = s.indexOf('=');
    if (eq < 0) throw new Error(`Expected assignment or command: '${s}'`);
    const lhs = s.slice(0, eq).trim().toLowerCase();
    const rhs = s.slice(eq + 1).trim();
    if (lhs.startsWith('$')) { env.set(lhs, unquote(rhs) ?? evalExpr(rhs, env.get)); continue; }
    if (lhs === 'route' || lhs === 'stoptype') { env.set(lhs, unquote(rhs) ?? rhs); continue; }
    if (!['shares', 'share', 'lmtprice', 'price', 'stopprice'].includes(lhs)) throw new Error(`Variable '${lhs}' is not writable`);
    env.set(lhs, evalExpr(rhs, env.get));
  }
}
