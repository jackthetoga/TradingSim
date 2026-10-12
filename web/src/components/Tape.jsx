import { useMemo, useRef, useState } from 'react';
import { Activity } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { S } from '../engine/state.js';
import { lsGet, lsSet } from '../engine/config.js';
import { fmtPx, fmtSize, nsToEtHms } from '../engine/time.js';

export default function Tape() {
  useTopics('market');
  const [minSize, setMinSize] = useState(() => Math.max(0, Number(lsGet('sim-tape-min-size-v1', 0)) || 0));
  const lastTop = useRef(0);
  const rows = useMemo(() => (minSize > 0 ? S.tape.filter((r) => r.size >= minSize) : S.tape), [S.tape, minSize]);
  const prevTop = lastTop.current;
  lastTop.current = rows[0]?.id ?? 0;

  // Buy vs sell volume over what is on the tape right now.
  let buy = 0, sell = 0;
  for (const r of S.tape) { if (r.side === 'ask') buy += r.size; else if (r.side === 'bid') sell += r.size; }
  const tot = buy + sell;

  return (
    <section className="panel" data-hk="tape">
      <div className="panel-head">
        <div className="panel-title"><Activity size={14} /> Time &amp; Sales</div>
        <span className="grow" />
        <label className="muted" style={{ fontSize: 11, display: 'flex', alignItems: 'center', gap: 6 }}>
          Min
          <input className="field sm mono" style={{ width: 64 }} type="number" min={0} step={100} value={minSize || ''} placeholder="0"
            onChange={(e) => { const v = Math.max(0, Number(e.target.value) || 0); setMinSize(v); lsSet('sim-tape-min-size-v1', v); }} />
        </label>
      </div>
      <div className="tape-stats">
        <div><span>Last</span><b>{fmtPx(S.lastTrade?.price) || '—'}</b></div>
        <div><span>Buy %</span><b className={tot && buy >= sell ? 'up' : 'down'}>{tot ? `${((100 * buy) / tot).toFixed(0)}%` : '—'}</b></div>
        <div><span>Prints</span><b>{S.tape.length}</b></div>
      </div>
      <div className="panel-body tape">
        {rows.length === 0 && <div className="empty">No prints yet.</div>}
        {rows.map((r) => {
          const cls = `${r.side} ${r.size >= 1000 ? 'big' : ''} ${r.size >= 5000 ? 'huge' : ''} ${r.id > prevTop && prevTop ? 'fresh' : ''}`;
          return (
            <div key={r.id} className={`tape-row ${cls}`}>
              <span className="t">{nsToEtHms(r.ts)}</span>
              <span>{fmtPx(r.price)}</span>
              <span>{fmtSize(r.size)}</span>
            </div>
          );
        })}
      </div>
    </section>
  );
}
