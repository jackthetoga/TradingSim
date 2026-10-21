import { useEffect, useState } from 'react';
import { Target, Play, Square, Tag, History } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { P, PRACTICE_TAGS, startPracticeSession, endPracticeSession, tagLastTrade } from '../engine/practice.js';
import { getJson } from '../engine/config.js';
import { fmtUsd } from '../engine/time.js';

const pct = (v) => (v == null ? '—' : `${(Number(v) * 100).toFixed(0)}%`);
const usd = (v) => (v == null ? '—' : fmtUsd(Number(v), { sign: true }));
const cls = (v) => (v == null ? '' : Number(v) > 0 ? 'up' : Number(v) < 0 ? 'down' : '');

/** Tiny equity curve: cumulative net across the session's round trips. */
function Spark({ points }) {
  const ys = (points || []).map((p) => Number(p?.equity ?? p?.net ?? p?.[1] ?? p)).filter(Number.isFinite);
  if (ys.length < 2) return null;
  const all = [0, ...ys];
  const lo = Math.min(...all), hi = Math.max(...all);
  const span = hi - lo || 1;
  const d = all.map((y, i) => `${i ? 'L' : 'M'}${(i / (all.length - 1)) * 100},${54 - ((y - lo) / span) * 50}`).join(' ');
  const zero = 54 - ((0 - lo) / span) * 50;
  const last = all[all.length - 1];
  const color = last >= 0 ? 'var(--up)' : 'var(--down)';
  return (
    <svg className="spark" viewBox="0 0 100 56" preserveAspectRatio="none">
      <line x1="0" x2="100" y1={zero} y2={zero} stroke="rgba(148,163,184,0.25)" strokeDasharray="2 2" vectorEffect="non-scaling-stroke" />
      <path d={d} fill="none" stroke={color} strokeWidth="1.6" vectorEffect="non-scaling-stroke" />
    </svg>
  );
}

function Summary({ s }) {
  const t = s?.totals || {};
  const disc = s?.discipline || {};
  return (
    <div className="card">
      <h4>Session results</h4>
      <Spark points={s.equity_curve} />
      <div className="stats" style={{ marginTop: 8 }}>
        <div className="stat"><span>Net</span><b className={cls(t.net)}>{usd(t.net)}</b></div>
        <div className="stat"><span>Trades</span><b>{t.trades ?? 0}</b></div>
        <div className="stat"><span>Win rate</span><b>{pct(t.win_rate)}</b></div>
        <div className="stat"><span>Profit factor</span><b>{t.profit_factor ?? '—'}</b></div>
        <div className="stat"><span>Avg win</span><b className="up">{usd(t.avg_win)}</b></div>
        <div className="stat"><span>Avg loss</span><b className="down">{usd(t.avg_loss)}</b></div>
        <div className="stat"><span>Fees</span><b>{t.fees != null ? fmtUsd(t.fees) : '—'}</b></div>
        <div className="stat"><span>Revenge trades</span><b className={disc.revenge_trades ? 'warn' : ''}>{disc.revenge_trades ?? 0}</b></div>
      </div>
      {(s.blind_reveals || []).length > 0 && (
        <div className="callout blue" style={{ marginTop: 10 }}>
          {s.blind_reveals.map((r) => <div key={r.alias}><b>{r.alias}</b> was <b>{r.symbol}</b> on {r.day}</div>)}
        </div>
      )}
      {(s.coach || []).map((c) => (
        <div key={`${c.symbol}-${c.day}`} className="hint" style={{ marginTop: 8 }}>
          <b style={{ color: 'var(--text-2)' }}>{c.symbol} {c.day}</b>: took {c.setups_taken}/{c.setups_detected} bot setups
          {c.off_script_entries ? `, ${c.off_script_entries} off-script` : ''}
          {c.avg_entry_delay_s != null ? `, avg entry ${c.avg_entry_delay_s}s late` : ''}
        </div>
      ))}
    </div>
  );
}

function PastSessions() {
  const [rows, setRows] = useState(null);
  useEffect(() => {
    getJson('/api/practice/sessions').then((r) => setRows(r.ok ? r.data?.sessions || [] : [])).catch(() => setRows([]));
  }, [P.lastSummary]);
  if (!rows?.length) return null;
  return (
    <div className="card">
      <h4><History size={13} /> Past sessions</h4>
      <table className="table">
        <tbody>
          {rows.slice(0, 8).map((r) => (
            <tr key={r.session_id}>
              <td className="num muted">{String(r.started_at || r.session_id).slice(0, 10)}</td>
              <td className="r num">{r.trades ?? '—'} tr</td>
              <td className="r num">{pct(r.win_rate)}</td>
              <td className={`r num ${cls(r.net)}`}>{usd(r.net)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export default function PracticePanel() {
  useTopics('practice');
  const [busy, setBusy] = useState(false);
  const run = async (fn) => { setBusy(true); try { await fn(); } finally { setBusy(false); } };
  return (
    <div className="panel-body pad stack">
      <div className="card">
        <h4><Target size={13} /> Practice session</h4>
        {P.session ? (
          <>
            <div className="hint">Recording every load, fill and tag as <span className="mono">{P.session.id}</span>. {P.fillsPosted} fill{P.fillsPosted === 1 ? '' : 's'} so far.</div>
            <div className="row" style={{ marginTop: 10 }}>
              <button className="btn danger" disabled={busy} onClick={() => run(endPracticeSession)}><Square size={13} />End &amp; grade</button>
            </div>
            <div className="form-section" style={{ marginTop: 12 }}><Tag size={11} /> Tag last trade</div>
            <div className="row" style={{ marginTop: 8 }}>
              {PRACTICE_TAGS.map((t) => <button key={t} className="chip" onClick={() => tagLastTrade(t)}>{t}</button>)}
            </div>
          </>
        ) : (
          <>
            <div className="hint">A session journals your trades server-side and ends with stats, a reveal for blind days, and a comparison against the bot's detected setups.</div>
            <div className="row" style={{ marginTop: 10 }}>
              <button className="btn primary" disabled={busy} onClick={() => run(startPracticeSession)}><Play size={13} />Start session</button>
            </div>
          </>
        )}
      </div>
      {P.lastSummary && <Summary s={P.lastSummary} />}
      <PastSessions />
    </div>
  );
}
