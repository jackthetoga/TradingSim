import { S } from './state.js';
import { emit } from './store.js';
import { setErr, setStatus } from './ui.js';
import { loadConfig, scheduleConfigSave, lsGet, lsSet } from './config.js';
import { E, sendEntry, roundLmtField } from './entry.js';
import { T, cancelAllOrders, flattenAll, buyingPower } from './trading.js';
import { runDasScript, getGlobalVar, setGlobalVar } from './das.js';
import {
  togglePlay, jumpBySeconds, stepSpeed, doNextSetup, doSkipToEnd,
} from './replay.js';

export const HK_CONTEXTS = ['global', 'entry', 'chart', 'tape', 'l2'];

export const HK_DEFAULTS = {
  global: {
    'Shift+B': { cmd: 'trade.buy', args: {} },
    'Shift+S': { cmd: 'trade.sell', args: {} },
    'Shift+F': { cmd: 'risk.flatten_all', args: {} },
    'Shift+C': { cmd: 'risk.cancel_all_orders', args: {} },
  },
  entry: {
    Enter: { cmd: 'trade.buy', args: {} },
    'Shift+Enter': { cmd: 'trade.sell', args: {} },
  },
  chart: {}, tape: {}, l2: {},
};

// Added after hotkeys.json v2; merged into older files once, only onto chords still free.
const HK_V3_DEFAULTS = {
  global: {
    Space: { cmd: 'replay.toggle', args: {} },
    'Alt+Left': { cmd: 'replay.back_1m', args: {} },
    'Alt+Right': { cmd: 'replay.fwd_1m', args: {} },
    'Alt+Shift+Left': { cmd: 'replay.back_5m', args: {} },
    'Alt+Shift+Right': { cmd: 'replay.fwd_5m', args: {} },
    '[': { cmd: 'replay.slower', args: {} },
    ']': { cmd: 'replay.faster', args: {} },
    N: { cmd: 'replay.next_setup', args: {} },
  },
};
for (const [ctx, m] of Object.entries(HK_V3_DEFAULTS)) Object.assign(HK_DEFAULTS[ctx], m);

export const BASE_COMMANDS = [
  { id: 'trade.buy', label: 'Buy (order ticket)' },
  { id: 'trade.sell', label: 'Sell (order ticket)' },
  { id: 'risk.flatten_all', label: 'Flatten all positions' },
  { id: 'risk.cancel_all_orders', label: 'Cancel all open orders' },
  { id: 'replay.toggle', label: 'Play / pause' },
  { id: 'replay.back_1m', label: 'Back 1 minute' },
  { id: 'replay.fwd_1m', label: 'Forward 1 minute' },
  { id: 'replay.back_5m', label: 'Back 5 minutes' },
  { id: 'replay.fwd_5m', label: 'Forward 5 minutes' },
  { id: 'replay.slower', label: 'Slower replay' },
  { id: 'replay.faster', label: 'Faster replay' },
  { id: 'replay.next_setup', label: 'Jump to next setup' },
  { id: 'replay.skip_end', label: 'Skip to end of data' },
];

const clone = (x) => JSON.parse(JSON.stringify(x));

function migrate(bindings, fromVersion) {
  const out = clone(bindings || {});
  if (Number(fromVersion || 0) >= 3) return out;
  for (const [ctx, m] of Object.entries(HK_V3_DEFAULTS)) {
    out[ctx] = out[ctx] || {};
    const used = new Set(Object.values(out[ctx]).map((b) => b?.cmd));
    for (const [chord, b] of Object.entries(m)) if (!out[ctx][chord] && !used.has(b.cmd)) out[ctx][chord] = clone(b);
  }
  return out;
}

export function normalizeHotkeys(obj) {
  const out = { version: 3, bindings: clone(HK_DEFAULTS), customCommands: {} };
  if (!obj || typeof obj !== 'object') return out;
  if (obj.bindings && typeof obj.bindings === 'object') {
    out.bindings = migrate(obj.bindings, obj.version);
    if (obj.customCommands && typeof obj.customCommands === 'object') out.customCommands = clone(obj.customCommands);
    return out;
  }
  out.bindings = migrate(obj, 1);
  return out;
}

export const HK = {
  bindings: clone(HK_DEFAULTS),
  custom: {},
  commands: [], // DAS scripts: [{id, name, script}]
  context: 'global',
  recording: null, // {context, cmd}
};

export async function initHotkeys() {
  const [hk, cmds] = await Promise.all([loadConfig('hotkeys'), loadConfig('commands')]);
  const st = normalizeHotkeys(hk ?? lsGet('sim-hotkeys-v1', null));
  HK.bindings = st.bindings;
  HK.custom = st.customCommands;
  const c = cmds ?? lsGet('sim-commands-v1', null);
  HK.commands = Array.isArray(c?.commands) ? c.commands.filter((x) => x && x.id) : [];
  emit('hotkeys');
}

function saveHotkeys() {
  const state = { version: 3, bindings: clone(HK.bindings), customCommands: clone(HK.custom) };
  lsSet('sim-hotkeys-v1', state);
  scheduleConfigSave('hotkeys', state);
  emit('hotkeys');
}

export function saveCommands() {
  const state = { version: 1, commands: clone(HK.commands) };
  lsSet('sim-commands-v1', state);
  scheduleConfigSave('commands', state);
  emit('hotkeys');
}

export function allCommands() {
  return [
    ...BASE_COMMANDS,
    ...HK.commands.map((c) => ({ id: `das:${c.id}`, label: c.name || c.id, script: c.script })),
    ...Object.entries(HK.custom).map(([id, m]) => ({ id, label: m?.label || id })),
  ];
}

export const commandLabel = (id) => allCommands().find((c) => c.id === id)?.label ?? String(id || '');

export function bindHotkey(context, chord, cmd) {
  HK.bindings[context] = HK.bindings[context] || {};
  HK.bindings[context][chord] = { cmd, args: {} };
  saveHotkeys();
}

export function unbindHotkey(context, chord) {
  if (HK.bindings[context]) delete HK.bindings[context][chord];
  saveHotkeys();
}

export function resetHotkeys() {
  HK.bindings = clone(HK_DEFAULTS);
  HK.custom = {};
  saveHotkeys();
}

export function newCommandId() {
  return `c_${Math.random().toString(16).slice(2)}_${Date.now().toString(16)}`;
}

function normalizeKey(k) {
  if (!k) return '';
  const map = { ' ': 'Space', Escape: 'Esc', ArrowUp: 'Up', ArrowDown: 'Down', ArrowLeft: 'Left', ArrowRight: 'Right' };
  if (map[k]) return map[k];
  return k.length === 1 ? k.toUpperCase() : k;
}

export function chordFromEvent(ev) {
  const parts = [];
  if (ev.ctrlKey) parts.push('Ctrl');
  if (ev.metaKey) parts.push('Meta');
  if (ev.altKey) parts.push('Alt');
  if (ev.shiftKey) parts.push('Shift');
  const key = normalizeKey(ev.key);
  if (!key || ['Control', 'Shift', 'Alt', 'Meta'].includes(key)) return null;
  parts.push(key);
  return parts.join('+');
}

function dasEnv() {
  const frozenAsk = S.book?.asks?.[0]?.[0] == null ? null : Number(S.book.asks[0][0]);
  const frozenBid = S.book?.bids?.[0]?.[0] == null ? null : Number(S.book.bids[0][0]);
  const pos = () => T.positions.get(S.symbol.toUpperCase());
  const st = S.sessionStats;
  const get = (name) => {
    const n = String(name || '').toLowerCase();
    switch (n) {
      case 'ask': case 'l2ask': return frozenAsk;
      case 'bid': case 'l2bid': return frozenBid;
      case 'last': return Number(S.lastTrade?.price ?? null);
      case 'hi': return st.hi; case 'lo': return st.lo; case 'open': return st.open; case 'pcl': return st.pcl;
      case 'buypower': return buyingPower();
      case 'ticker': return S.symbol.toUpperCase();
      case 'position': case 'pos': return Number(pos()?.shares ?? 0);
      case 'costbasis': { const c = pos()?.avgCost; return c == null ? null : Number(c); }
      case 'shares': case 'share': return Number(E.shares || 0);
      case 'lmtprice': case 'price': return Number(E.lmt || 0);
      case 'stopprice': return Number(E.stop || 0);
      case 'route': return String(E.route || '');
      case 'stoptype': return String(E.type || '');
      default:
        if (n.startsWith('$')) return getGlobalVar(n);
        throw new Error(`Unknown variable: ${name}`);
    }
  };
  const set = (name, v) => {
    const n = String(name || '').toLowerCase();
    if (n === 'shares' || n === 'share') E.shares = Math.max(0, Math.floor(Number(v)));
    else if (n === 'lmtprice' || n === 'price') { E.lmt = String(Number(v)); roundLmtField(); }
    else if (n === 'stopprice') E.stop = String(Number(v));
    else if (n === 'route') E.route = String(v);
    else if (n === 'stoptype') E.type = String(v).toUpperCase();
    else if (n.startsWith('$')) setGlobalVar(n, v);
    else throw new Error(`Variable '${name}' is read-only`);
    emit('entry');
  };
  return { get, set };
}

export function executeCommand(id) {
  const cmd = String(id || '');
  const simple = {
    'trade.buy': () => sendEntry('BUY'),
    'trade.sell': () => sendEntry('SELL'),
    'risk.cancel_all_orders': () => cancelAllOrders(),
    'risk.flatten_all': () => flattenAll(),
    'replay.toggle': () => togglePlay(),
    'replay.back_1m': () => jumpBySeconds(-60),
    'replay.fwd_1m': () => jumpBySeconds(60),
    'replay.back_5m': () => jumpBySeconds(-300),
    'replay.fwd_5m': () => jumpBySeconds(300),
    'replay.slower': () => stepSpeed(-1),
    'replay.faster': () => stepSpeed(1),
    'replay.next_setup': () => doNextSetup(),
    'replay.skip_end': () => doSkipToEnd(),
  };
  if (simple[cmd]) { simple[cmd](); return; }
  if (cmd.startsWith('das:')) {
    const c = HK.commands.find((x) => String(x.id) === cmd.slice(4));
    if (!c) { setErr(`Unknown DAS command: ${cmd}`); return; }
    try {
      runDasScript(String(c.script || ''), dasEnv(), { buy: () => sendEntry('BUY'), sell: () => sendEntry('SELL'), cancelAll: cancelAllOrders });
      setStatus(`Ran command: ${c.name || c.id}`);
    } catch (e) {
      setErr(`Command failed: ${e?.message ?? e}`);
    }
    return;
  }
  if (cmd.startsWith('custom:')) {
    const seen = new Set();
    const run = (cid) => {
      if (!cid || seen.has(cid)) { if (cid) setErr(`Custom command loop: ${cid}`); return; }
      seen.add(cid);
      if (!cid.startsWith('custom:')) { executeCommand(cid); return; }
      const m = HK.custom[cid];
      if (Array.isArray(m?.steps) && m.steps.length) for (const st of m.steps) run(st?.cmd);
      else if (m?.alias) run(m.alias);
    };
    run(cmd);
    return;
  }
  setErr(`Unknown command: ${cmd}`);
}

const isTyping = (ev) => {
  const t = ev?.target;
  const tag = (t?.tagName || '').toLowerCase();
  return tag === 'input' || tag === 'textarea' || tag === 'select' || !!t?.isContentEditable;
};

export function setHotkeyContext(ctx) {
  if (HK.context !== ctx) HK.context = ctx;
}

export function startRecording(context, cmd) {
  HK.recording = { context, cmd };
  emit('hotkeys');
}

export function handleKeydown(ev) {
  if (HK.recording) {
    if (ev.key === 'Escape') { HK.recording = null; emit('hotkeys'); ev.preventDefault(); return; }
    const ch = chordFromEvent(ev);
    if (!ch) return;
    ev.preventDefault();
    ev.stopPropagation();
    const { context, cmd } = HK.recording;
    HK.recording = null;
    bindHotkey(context, ch, cmd);
    setStatus(`Bound ${commandLabel(cmd)} (${context}) to ${ch}`);
    return;
  }
  // The order ticket's own inputs still honor its Enter/Shift+Enter bindings.
  const inEntry = ev.target?.closest?.('[data-hk="entry"]');
  if (isTyping(ev) && !(inEntry && ev.key === 'Enter')) return;
  const ch = chordFromEvent(ev);
  if (!ch) return;
  const ctx = inEntry ? 'entry' : HK.context || 'global';
  const b = HK.bindings?.[ctx]?.[ch] || HK.bindings?.global?.[ch];
  if (!b) return;
  ev.preventDefault();
  try { executeCommand(b.cmd); } catch (e) { setErr(`Hotkey failed: ${e?.message ?? e}`); }
}
