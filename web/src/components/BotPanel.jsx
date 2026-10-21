import { useEffect, useState } from 'react';
import { Bot, ChevronLeft, ChevronRight, RefreshCw, Save } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { OV } from '../engine/overlay.js';
import {
  BOT, botRunLabel, candidateFactors, scanBotRuns, reviewQueue, reviewCurrent, selectBotRun, openReviewItem,
  saveReviewNote, navigateReview, setReviewMode, botSeekTo, setBotToggles,
} from '../engine/bot.js';
import { nsToEtHms } from '../engine/time.js';

const px = (v) => (Number.isFinite(Number(v)) ? Number(v).toFixed(2) : '—');

function Review() {
  const rv = BOT.review;
  const q = reviewQueue();
  const item = reviewCurrent();
  const [note, setNote] = useState('');
  const [dirty, setDirty] = useState(false);
  useEffect(() => { setNote(item?.review?.note || ''); setDirty(false); }, [item?.candidate_id]);

  // Unsaved notes are saved before moving, so a review is never lost by navigating.
  const go = async (fn) => {
    if (dirty && !(await saveReviewNote(note))) return;
    setDirty(false);
    await fn();
  };
  const save = async () => { if (await saveReviewNote(note)) setDirty(false); };

  return (
    <div className="card">
      <h4>Review queue</h4>
      <div className="row">
        <div className="seg">
          <button className={rv.mode === 'trade' ? 'on' : ''} onClick={() => go(() => setReviewMode('trade'))}>Trades</button>
          <button className={rv.mode === 'near_miss' ? 'on' : ''} onClick={() => go(() => setReviewMode('near_miss'))}>Near misses</button>
        </div>
        <span className="grow" />
        <button className="btn sm icon" disabled={!item || rv.index <= 0 || rv.saving} onClick={() => go(() => navigateReview(-1))}><ChevronLeft size={13} /></button>
        <span className="mono muted" style={{ fontSize: 11 }}>{item ? rv.index + 1 : 0} / {q.length}</span>
        <button className="btn sm icon" disabled={!item || rv.index >= q.length - 1 || rv.saving} onClick={() => go(() => navigateReview(1))}><ChevronRight size={13} /></button>
      </div>
      {!item ? (
        <div className="hint" style={{ marginTop: 10 }}>{rv.mode === 'trade' ? 'No taken trades in this run.' : 'No 1–2 factor near misses in this run.'}</div>
      ) : (
        <div className="stack" style={{ marginTop: 10, gap: 8 }}>
          <div>
            <b>{item.symbol}</b> <span className="mono muted">{item.day}</span> · {item.detector} {item.grade}
            <div className="hint mono">entry {px(item.trigger_px)} · stop {px(item.stop_px)} · target {px(item.target_px)}</div>
            <div className="hint">
              {item.item_type === 'trade'
                ? <>{item.reason || 'trade'} · <span className={Number(item.pnl) >= 0 ? 'up' : 'down'}>{px(item.pnl)}</span>{Number.isFinite(Number(item.realized_r)) ? ` · ${Number(item.realized_r).toFixed(2)}R` : ''}</>
                : <>blocked by <span className="warn">{(item.blocking_factors || []).join(', ')}</span></>}
            </div>
            {!rv.complete && <div className="hint warn">Older export: re-export for regime/risk near misses.</div>}
          </div>
          <div className="row">
            <button className="btn sm" disabled={rv.saving} onClick={() => openReviewItem(item, 'before')}>Before</button>
            <button className="btn sm" disabled={rv.saving} onClick={() => openReviewItem(item, 'after')}>After</button>
          </div>
          <textarea className="field" rows={3} placeholder="What did you see? Would you take it?" value={note}
            onChange={(e) => { setNote(e.target.value); setDirty(true); }} />
          <div className="row">
            <button className="btn sm primary" disabled={!dirty || rv.saving} onClick={save}><Save size={12} />Save note</button>
            <span className="hint">{rv.status}</span>
          </div>
        </div>
      )}
    </div>
  );
}

function SessionRows() {
  const bs = OV.botSession;
  if (!bs) return null;
  if (!bs.present) return <div className="hint">This run has nothing for this symbol and day.</div>;
  const trades = bs.trades || [];
  const cands = bs.candidates || [];
  const byId = new Map(cands.map((c) => [c.candidate_id, c]));
  const rejects = cands.filter((c) => c.outcome !== 'emitted');
  const pnl = trades.reduce((a, t) => a + (Number(t.pnl) || 0), 0);
  const rows = [];
  if (OV.botShowFills) for (const t of trades) rows.push({ k: `t-${t.candidate_id}`, ts: byId.get(t.candidate_id)?.ts_ns, kind: 'TRADE', t });
  if (OV.botShowRejects) for (const c of rejects) rows.push({ k: `c-${c.candidate_id}`, ts: c.ts_ns, kind: 'refused', c });
  rows.sort((a, b) => Number(a.ts ?? 0) - Number(b.ts ?? 0));
  return (
    <div className="card">
      <h4>This session</h4>
      <div className="hint">{trades.length} trade(s), P&amp;L <span className={pnl >= 0 ? 'up' : 'down'}>{pnl.toFixed(2)}</span> · {cands.length} structures, {rejects.length} refused. Click a row to rewind there.</div>
      {rows.length > 0 && (
        <table className="table" style={{ marginTop: 8 }}>
          <tbody>
            {rows.map((r) => (
              <tr key={r.k} className="clickable" onClick={() => r.ts && botSeekTo(r.ts)}>
                <td className="num muted">{r.ts ? nsToEtHms(r.ts) : ''}</td>
                {r.t ? (
                  <>
                    <td><span className="side-pill BUY">TRADE</span> <span className="muted">{r.t.detector}</span></td>
                    <td className="r num">{px(r.t.trigger_px)} → {px(r.t.exit_px ?? r.t.target_px)}</td>
                    <td className={`r num ${Number(r.t.pnl) >= 0 ? 'up' : 'down'}`}>{px(r.t.pnl)}</td>
                  </>
                ) : (
                  <>
                    <td><span className="muted">refused</span> <span className="muted">{r.c.detector}</span></td>
                    <td className="r num">{px(r.c.trigger_px)}</td>
                    <td className="r muted" style={{ whiteSpace: 'normal' }}>{candidateFactors(r.c).join(', ')}</td>
                  </>
                )}
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

export default function BotPanel() {
  useTopics('bot');
  useEffect(() => { if (!BOT.runs.length) scanBotRuns(); }, []);
  return (
    <div className="panel-body pad stack">
      <div className="card">
        <h4><Bot size={13} /> Bot overlay</h4>
        <div className="row">
          <select className="field" style={{ flex: 1, minWidth: 0 }} value={BOT.run || ''} onChange={(e) => selectBotRun(e.target.value)}>
            <option value="">{BOT.runs.length ? 'No bot run' : 'No exported runs found'}</option>
            {BOT.runs.map((r) => <option key={r.run_id} value={r.run_id} title={botRunLabel(r).detail}>{botRunLabel(r).short}</option>)}
          </select>
          <button className="btn icon" onClick={scanBotRuns} title="Rescan bot runs"><RefreshCw size={13} /></button>
        </div>
        <div className="row" style={{ marginTop: 10, gap: 16 }}>
          <label className="check"><input type="checkbox" checked={OV.botShowFills} onChange={(e) => setBotToggles({ fills: e.target.checked })} />Bot trades</label>
          <label className="check"><input type="checkbox" checked={OV.botShowRejects} onChange={(e) => setBotToggles({ rejects: e.target.checked })} />Refused setups</label>
        </div>
      </div>
      {BOT.run && <Review />}
      {BOT.run && <SessionRows />}
    </div>
  );
}
