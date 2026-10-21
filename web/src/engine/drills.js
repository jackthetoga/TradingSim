/**
 * Skill drills: short blind replays the server built around one moment a skill needs. The page
 * gets the alias, blind clock, a briefing, alert and checkpoint times -- never how it ends.
 */
import { S, nowNs } from './state.js';
import { emit, bus } from './store.js';
import { setErr, setStatus, showToast } from './ui.js';
import { getJson, postJson } from './config.js';
import { T } from './trading.js';
import { doLoad, doPause, doPlay, enterBlind, exitBlindDay, jumpToNs, stopStream } from './replay.js';

export const D = {
  drill: null, // {id, view, shown:Set, done:Set, answers:{}, plans:[], pausedCp, ending, finished, report}
  skills: null,
  history: [],
  busy: '',
  params: { base_size: '', bailout_s: '', max_loss: '' },
  rossBailout: (() => { try { return localStorage.getItem('drillRossBailout') === '1'; } catch { return false; } })(),
};

export function setRossBailout(on) {
  D.rossBailout = !!on;
  try { localStorage.setItem('drillRossBailout', on ? '1' : '0'); } catch { /* storage unavailable */ }
  emit('drills');
}

/**
 * The checkpoint to stop for at `ns`. The stream lands up to a flush past where it was stopped,
 * so it stops early by more than that and then steps forward to exactly the checkpoint.
 */
export function nextCheckpoint(view, done, ns, speed) {
  const margin = Math.max(1.5e9, 0.6e9 * Math.max(1, Number(speed) || 1));
  for (const cp of view?.checkpoints || []) {
    if (done.has(cp.id)) continue;
    return Number(ns) >= Number(cp.ts_ns) - margin ? cp : null;
  }
  return null;
}

export const dueAlerts = (view, shown, ns) => (view?.alerts || []).filter((a) => !shown.has(a.id) && Number(ns) >= Number(a.ts_ns));

/** Skip Ahead lands shortly before the next pause or alert (never past one, never backwards). */
export function skipTarget(view, done, shown, ns) {
  const cur = Number(ns);
  const marks = [];
  for (const cp of view.checkpoints || []) if (!done.has(cp.id)) marks.push(Number(cp.ts_ns) - 20e9);
  for (const a of view.alerts || []) if (!shown.has(a.id)) marks.push(Number(a.ts_ns) - 30e9);
  if (marks.length) { const next = Math.min(...marks); return next > cur + 1e9 ? next : null; }
  const pendingCp = (view.checkpoints || []).some((cp) => !done.has(cp.id));
  const end = Number(view.end_ts_ns) - 5e9;
  return view.mode === 'quiz' && !pendingCp && end > cur + 1e9 ? end : null;
}

/** Declared plans plus every resting sell-stop on the drill symbol (a stop order is a declared stop). */
export function collectPlans(declared, orderList, alias) {
  const out = (declared || []).map((p) => ({ ...p }));
  const sym = String(alias || '').toUpperCase();
  for (const o of orderList || []) {
    if (!o || String(o.symbol).toUpperCase() !== sym || String(o.side).toUpperCase() !== 'SELL') continue;
    if (o.type !== 'STOP' && o.type !== 'STOPLMT') continue;
    const stop = Number(o.stopPx), ts = Number(o.ts_intent_ns);
    if (!(stop > 0) || !(ts > 0)) continue;
    out.push({ ts_ns: ts, stop, source: 'order' });
  }
  return out.sort((a, b) => a.ts_ns - b.ts_ns);
}

const collectFills = (fills, alias) => fills
  .filter((f) => String(f.symbol).toUpperCase() === String(alias || '').toUpperCase())
  .map((f) => ({ ts_ns: Number(f.ts_ns), side: f.side, qty: Number(f.qty), price: Number(f.price), fee: Number(f.fee || 0) }));

export const drillActive = () => !!(D.drill && !D.drill.finished);

export async function loadDrillSkills() {
  const [s, h] = await Promise.all([
    getJson('/api/drills/skills').then((r) => (r.ok ? r.data : null)).catch(() => null),
    getJson('/api/drills/history?limit=12').then((r) => (r.ok ? r.data : null)).catch(() => null),
  ]);
  if (s) {
    D.skills = s;
    const d = s.defaults || {};
    for (const k of ['base_size', 'bailout_s', 'max_loss']) if (D.params[k] === '' && d[k] != null) D.params[k] = String(d[k]);
  }
  if (h) D.history = h.drills || [];
  emit('drills');
}

export async function startDrill(skill) {
  if (drillActive() && !window.confirm('Abandon the current drill? It will not be graded.')) return;
  if (S.blindMode) await exitBlindDay(!D.drill);
  D.drill = null;
  stopStream();
  S.isPaused = true;
  setErr('');
  setStatus('Building drill… (first runs mine new sessions, a few seconds)');
  D.busy = 'Building drill…';
  emit('drills', 'replay');
  const params = {};
  for (const k of ['base_size', 'bailout_s', 'max_loss']) { const v = Number(D.params[k]); if (v) params[k] = v; }
  params.ross_bailout = D.rossBailout;
  const { ok, status, data } = await postJson('/api/drills/start', { skill, params });
  D.busy = '';
  if (!ok || !data?.alias) { setErr(`Drill failed to start: ${data?.detail ?? status}`); setStatus(''); emit('drills'); return; }
  D.drill = { id: data.drill_id, view: data, shown: new Set(), done: new Set(), answers: {}, plans: [], pausedCp: null, ending: false, finished: false, report: null };
  enterBlind(data);
  await doLoad();
  emit('drills');
  setStatus(`Drill ready${data.random ? ' (random)' : ''}: ${data.name}. Read the briefing, then Play.`);
}

export async function finishDrill() {
  const d = D.drill;
  if (!d || d.finished) return;
  stopStream();
  S.isPaused = true;
  emit('replay');
  const alias = d.view.alias;
  setStatus('Grading drill…');
  const { ok, status, data } = await postJson('/api/drills/finish', {
    drill_id: d.id, fills: collectFills(T.fills, alias), plans: collectPlans(d.plans, Array.from(T.orders.values()), alias), answers: d.answers,
  });
  if (!ok || !data) { d.ending = false; setErr(`Drill grading failed: ${data?.detail ?? status}`); return; }
  d.finished = true;
  d.report = data;
  if (S.blindMode) await exitBlindDay(false); // the report carries the reveal
  setStatus(data.headline || 'Drill graded');
  bus.emit('focus-tool', 'drills');
  await loadDrillSkills();
}

export function declarePlan({ stop, target, grade }) {
  const d = D.drill;
  if (!d || d.finished) return;
  const n = (v) => { const x = Number(v); return Number.isFinite(x) && x > 0 ? x : null; };
  const p = { ts_ns: Number(nowNs()), stop: n(stop), target: n(target), grade: grade || null };
  if (p.stop == null && p.target == null) { setErr('Plan: enter a stop and/or a target.'); return; }
  d.plans.push(p);
  setStatus(`Plan declared: stop ${p.stop ?? '—'} · target ${p.target ?? '—'}${p.grade ? ` · ${p.grade}` : ''}`);
  emit('drills');
}

export function submitCheckpoint(choice, multi) {
  const d = D.drill;
  if (!d?.pausedCp) return;
  const cp = d.view.checkpoints.find((c) => c.id === d.pausedCp);
  if (!cp) return;
  if (cp.choices.single && !choice) { setErr('Pick an answer first (or press Play to skip it).'); return; }
  d.answers[cp.id] = { choice: choice || null, multi: multi || [] };
  d.done.add(cp.id);
  d.pausedCp = null;
  setErr('');
  emit('drills');
  doPlay();
}

export async function skipAhead() {
  const d = D.drill;
  if (!d || d.finished) return;
  const t = skipTarget(d.view, d.done, d.shown, nowNs());
  if (t == null) { setStatus('Nothing to skip to: the next moment is close.'); return; }
  await jumpToNs(t);
}

bus.on('playhead', (ns) => {
  const d = D.drill;
  if (!d || d.finished || d.ending || S.blindAlias !== d.view.alias) return;
  if (d.pausedCp) {
    // Play pressed without answering: the checkpoint counts as skipped.
    if (!S.isPaused) { d.done.add(d.pausedCp); d.pausedCp = null; emit('drills'); }
    return;
  }
  const due = dueAlerts(d.view, d.shown, ns);
  for (const a of due) { d.shown.add(a.id); showToast(a.text, { kind: 'warn', ttl: 12000 }); }
  if (due.length) emit('drills');
  const cp = nextCheckpoint(d.view, d.done, ns, S.speed);
  if (cp) {
    d.pausedCp = cp.id;
    setTimeout(async () => {
      doPause();
      // Forward to the checkpoint's own second, never past it: the question is about that moment.
      const at = Math.floor(Number(cp.ts_ns) / 1e9) * 1e9;
      if (Number(S.playheadNs ?? 0) < at) await jumpToNs(at);
      setStatus('Drill checkpoint: answer in the Drills panel');
      bus.emit('focus-tool', 'drills');
      emit('drills');
    }, 0);
    return;
  }
  if (Number(ns) >= Number(d.view.end_ts_ns)) {
    d.ending = true;
    setTimeout(async () => { doPause(); await finishDrill(); }, 0);
  }
});
