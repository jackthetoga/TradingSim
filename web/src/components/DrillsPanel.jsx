import { useEffect, useState } from 'react';
import { GraduationCap, Play, Flag, FastForward, CheckCircle2, XCircle, Circle, Loader2, Shuffle } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { S } from '../engine/state.js';
import { D, drillActive, loadDrillSkills, startDrill, finishDrill, declarePlan, submitCheckpoint, skipAhead, setRossBailout } from '../engine/drills.js';
import { doPlay } from '../engine/replay.js';
import { nsToEtHms, fmtUsd } from '../engine/time.js';
import { emit } from '../engine/store.js';

function Checkpoint({ cp }) {
  const [choice, setChoice] = useState('');
  const [multi, setMulti] = useState([]);
  const single = cp.choices?.single || null;
  const many = cp.choices?.multi || null;
  return (
    <div className="drill-cp">
      <div style={{ fontWeight: 600, marginBottom: 6 }}>Checkpoint · {nsToEtHms(cp.ts_ns)}</div>
      <div style={{ marginBottom: 6 }}>{cp.prompt}</div>
      {single && single.map((c) => (
        <label key={c.id} className="choice">
          <input type="radio" name={`cp-${cp.id}`} checked={choice === c.id} onChange={() => setChoice(c.id)} />{c.label}
        </label>
      ))}
      {many && (
        <>
          <div className="hint" style={{ marginTop: 8 }}>Tick everything you see:</div>
          {many.map((c) => (
            <label key={c.id} className="choice">
              <input type="checkbox" checked={multi.includes(c.id)} onChange={(e) => setMulti(e.target.checked ? [...multi, c.id] : multi.filter((x) => x !== c.id))} />{c.label}
            </label>
          ))}
        </>
      )}
      <div className="row" style={{ marginTop: 10 }}>
        <button className="btn primary" onClick={() => submitCheckpoint(choice, multi)}>Submit &amp; continue</button>
        <button className="btn ghost" onClick={() => doPlay()}>Skip</button>
      </div>
    </div>
  );
}

function PlanForm() {
  const [stop, setStop] = useState('');
  const [target, setTarget] = useState('');
  const [grade, setGrade] = useState('');
  return (
    <div className="card">
      <h4><Flag size={13} /> Declare a plan</h4>
      <div className="ticket-row">
        <label className="labeled"><span>Stop</span><input className="field sm mono" value={stop} onChange={(e) => setStop(e.target.value)} /></label>
        <label className="labeled"><span>Target</span><input className="field sm mono" value={target} onChange={(e) => setTarget(e.target.value)} /></label>
      </div>
      <div className="row" style={{ marginTop: 8 }}>
        <div className="seg">
          {['A', 'B', 'C'].map((g) => <button key={g} className={grade === g ? 'on' : ''} onClick={() => setGrade(grade === g ? '' : g)}>{g}</button>)}
        </div>
        <span className="grow" />
        <button className="btn sm" onClick={() => { declarePlan({ stop, target, grade }); setStop(''); setTarget(''); }}>Declare</button>
      </div>
      <div className="hint" style={{ marginTop: 6 }}>A resting sell-stop order also counts as a declared stop.</div>
    </div>
  );
}

function Active() {
  const d = D.drill;
  const v = d.view;
  const b = v.briefing || {};
  const cp = d.pausedCp ? v.checkpoints.find((c) => c.id === d.pausedCp) : null;
  return (
    <div className="stack">
      <div className="card">
        <h4><GraduationCap size={13} /> {b.title || v.name} <span className="badge blind" style={{ marginLeft: 'auto' }}>{v.alias}</span></h4>
        {b.task && <div style={{ marginBottom: 6 }}>{b.task}</div>}
        {Array.isArray(b.rules) && b.rules.length > 0 && <ul className="clean">{b.rules.map((r) => <li key={r}>{r}</li>)}</ul>}
        {b.context && <div className="hint" style={{ marginTop: 6 }}>{b.context}</div>}
        <div className="hint mono" style={{ marginTop: 6 }}>{nsToEtHms(v.start_ts_ns)} → {nsToEtHms(v.end_ts_ns)} · {d.done.size}/{v.checkpoints.length} checkpoints</div>
        <div className="row" style={{ marginTop: 10 }}>
          <button className="btn" onClick={skipAhead} disabled={!!cp}><FastForward size={13} />Skip ahead</button>
          <span className="grow" />
          <button className="btn danger" onClick={() => window.confirm('Finish and grade this drill now?') && finishDrill()}>Finish &amp; grade</button>
        </div>
      </div>
      {cp && <Checkpoint key={cp.id} cp={cp} />}
      {v.mode === 'trade' && <PlanForm />}
      {d.plans.length > 0 && (
        <div className="hint">Plans: {d.plans.map((p, i) => <span key={i} className="chord" style={{ marginRight: 4 }}>{nsToEtHms(p.ts_ns)} stop {p.stop ?? '—'} tgt {p.target ?? '—'}{p.grade ? ` ${p.grade}` : ''}</span>)}</div>
      )}
      {Array.isArray(b.why) && b.why.length > 0 && (
        <details className="adv card">
          <summary>Why this drill</summary>
          <ul className="clean">{b.why.map((w) => <li key={w}>{w}</li>)}</ul>
        </details>
      )}
    </div>
  );
}

function Report({ r }) {
  const Mark = ({ ok }) => (ok === true ? <CheckCircle2 size={14} color="var(--up)" /> : ok === false ? <XCircle size={14} color="var(--down)" /> : <Circle size={14} color="var(--muted)" />);
  return (
    <div className="card">
      <div className="row" style={{ alignItems: 'baseline' }}>
        <span style={{ fontSize: 28, fontWeight: 700, fontFamily: 'var(--mono)' }} className={r.passed ? 'up' : 'down'}>{r.score}</span>
        <span className="muted">/100</span>
        <span className={`badge ${r.passed ? 'live' : ''}`} style={{ marginLeft: 'auto' }}>{r.passed ? 'Pass' : 'Needs work'}</span>
      </div>
      <div style={{ fontWeight: 600, margin: '4px 0 8px' }}>{r.name}</div>
      {(r.items || []).map((it, i) => <div key={i} className="row" style={{ alignItems: 'flex-start', flexWrap: 'nowrap', marginBottom: 4 }}><Mark ok={it.ok} /><span style={{ fontSize: 12 }}>{it.text}</span></div>)}
      {(r.checkpoints || []).map((c) => (
        <div key={c.id} className="hint" style={{ marginTop: 8 }}>
          <b style={{ color: 'var(--text-2)' }}>{c.prompt}</b> — {c.score}/100
          {c.your_choice != null && <div>You: {c.your_choice || '—'} · Correct: {c.correct_choice}</div>}
          {c.outcome && <div>{c.outcome}</div>}
        </div>
      ))}
      <div className="hint" style={{ marginTop: 8 }}>{r.trades} trade(s) · net {fmtUsd(r.net ?? 0, { sign: true })}</div>
      {r.reveal && <div className="callout blue" style={{ marginTop: 10 }}><b>{r.reveal.alias}</b> was <b>{r.reveal.symbol}</b> on {r.reveal.day} ({String(r.reveal.start_et || '').slice(11, 19)} ET){r.reveal.context ? ` · ${r.reveal.context}` : ''}</div>}
    </div>
  );
}

function Picker() {
  const skills = D.skills?.skills || [];
  return (
    <div className="stack">
      <div className="card">
        <h4><GraduationCap size={13} /> Skill drills</h4>
        <div className="hint">Short blind replays built around one moment a skill needs. You get a briefing, alerts and checkpoint questions, then a grade and the reveal.</div>
        <div className="row" style={{ marginTop: 10 }}>
          {['base_size', 'bailout_s', 'max_loss'].map((k) => (
            <label key={k} className="labeled" style={{ flex: 1, minWidth: 70 }}>
              <span>{k === 'base_size' ? 'Size' : k === 'bailout_s' ? 'Bailout s' : 'Max loss'}</span>
              <input className="field sm mono" value={D.params[k]} onChange={(e) => { D.params[k] = e.target.value; emit('drills'); }} />
            </label>
          ))}
        </div>
        <label className="choice" style={{ marginTop: 8 }} title="If your entry is not working within the bailout seconds, your exit is graded on getting flat instead of on matching his exit">
          <input type="checkbox" checked={D.rossBailout} onChange={(e) => setRossBailout(e.target.checked)} />
          Grade breakout-or-bailout ({D.params.bailout_s || 10}s) on Ross drills
        </label>
        <button className="btn primary" style={{ marginTop: 10, width: '100%' }} disabled={!!D.busy} onClick={() => startDrill('random')}>
          {D.busy ? <><Loader2 size={13} className="spin" />{D.busy}</> : <><Shuffle size={13} />Random drill (weighted to weak skills)</>}
        </button>
      </div>
      {skills.map((s) => (
        <div key={s.id} className="card" style={{ cursor: D.busy ? 'progress' : 'pointer' }} onClick={() => !D.busy && startDrill(s.id)}>
          <h4>
            {s.name}
            <span className="grow" />
            {s.last_score != null && <span className={`mono ${s.last_score >= (D.skills.pass_score ?? 70) ? 'up' : 'down'}`} style={{ fontSize: 12 }}>{s.last_score}</span>}
            <Play size={12} color="var(--muted)" />
          </h4>
          <div className="hint">{s.summary}</div>
          <div className="hint mono" style={{ marginTop: 4 }}>{s.kind} · {s.attempts} attempt{s.attempts === 1 ? '' : 's'}{s.recent_avg != null ? ` · avg ${s.recent_avg}` : ''}</div>
        </div>
      ))}
      {D.history.length > 0 && (
        <div className="card">
          <h4>Recent</h4>
          <table className="table"><tbody>
            {D.history.map((h) => (
              <tr key={h.drill_id}>
                <td>{h.name}</td>
                <td className="muted mono">{h.symbol} {h.day}</td>
                <td className={`r num ${h.passed ? 'up' : 'down'}`}>{h.score}</td>
              </tr>
            ))}
          </tbody></table>
        </div>
      )}
    </div>
  );
}

export default function DrillsPanel() {
  useTopics('drills', 'blind');
  useEffect(() => { if (!D.skills) loadDrillSkills(); }, []);
  const active = drillActive() && S.blindAlias === D.drill?.view?.alias;
  return (
    <div className="panel-body pad">
      {active ? <Active /> : (
        <div className="stack">
          {D.drill?.report && <Report r={D.drill.report} />}
          {D.drill?.report && <button className="btn" onClick={() => { D.drill = null; emit('drills'); }}>Back to skills</button>}
          {!D.drill?.report && <Picker />}
        </div>
      )}
    </div>
  );
}
