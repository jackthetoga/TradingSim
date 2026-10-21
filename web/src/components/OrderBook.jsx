import { useEffect, useRef, useState } from 'react';
import { Layers, Palette, ChevronUp, ChevronDown, X, Plus, RotateCcw } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { S } from '../engine/state.js';
import { liveOrders } from '../engine/trading.js';
import { fmtPx, fmtSize } from '../engine/time.js';
import {
  L2, tierBg, setL2Style, setTierColor, moveTierColor, removeTierColor, addTierColor, resetTierColors,
} from '../engine/l2colors.js';

const LEVELS = 10;

function TierEditor({ onClose }) {
  useTopics('l2colors');
  const ref = useRef(null);
  useEffect(() => {
    const onDown = (e) => { if (ref.current && !ref.current.contains(e.target) && !e.target.closest?.('[data-tier-toggle]')) onClose(); };
    window.addEventListener('mousedown', onDown);
    return () => window.removeEventListener('mousedown', onDown);
  }, [onClose]);
  return (
    <div className="popover tier-pop" ref={ref}>
      <div className="row" style={{ marginBottom: 8 }}>
        <b style={{ fontSize: 12 }}>Level 2 colors</b>
        <span className="grow" />
        <div className="seg">
          <button className={L2.style === 'tiers' ? 'on' : ''} onClick={() => setL2Style('tiers')}>Tiers</button>
          <button className={L2.style === 'depth' ? 'on' : ''} onClick={() => setL2Style('depth')}>Depth bars</button>
        </div>
      </div>
      <div className="hint" style={{ marginBottom: 8 }}>Each book level takes the next color, cycling through the list.</div>
      {L2.colors.map((c, i) => (
        <div key={i} className="tier-row">
          <span className="mono muted">{i + 1}</span>
          <input type="color" value={c} onChange={(e) => setTierColor(i, e.target.value)} aria-label={`Tier ${i + 1} color`} />
          <span className="mono" style={{ fontSize: 11 }}>{c}</span>
          <span className="grow" />
          <button className="btn sm icon ghost" disabled={i === 0} onClick={() => moveTierColor(i, -1)} title="Move up"><ChevronUp size={12} /></button>
          <button className="btn sm icon ghost" disabled={i === L2.colors.length - 1} onClick={() => moveTierColor(i, 1)} title="Move down"><ChevronDown size={12} /></button>
          <button className="btn sm icon ghost danger" disabled={L2.colors.length <= 1} onClick={() => removeTierColor(i)} title="Remove"><X size={12} /></button>
        </div>
      ))}
      <div className="row" style={{ marginTop: 8 }}>
        <button className="btn sm" onClick={addTierColor}><Plus size={12} />Add color</button>
        <button className="btn sm" onClick={resetTierColors}><RotateCcw size={12} />Reset</button>
      </div>
    </div>
  );
}

export default function OrderBook() {
  useTopics('market', 'trading', 'l2colors');
  const [editing, setEditing] = useState(false);
  const tiers = L2.style === 'tiers';
  const bids = S.book?.bids || [];
  const asks = S.book?.asks || [];
  const bb = bids[0]?.[0], ba = asks[0]?.[0];
  const spread = bb != null && ba != null ? ba - bb : null;
  const maxSz = Math.max(1, ...bids.slice(0, LEVELS).map((l) => Number(l?.[1]) || 0), ...asks.slice(0, LEVELS).map((l) => Number(l?.[1]) || 0));
  const bidTot = bids.slice(0, LEVELS).reduce((a, l) => a + (Number(l?.[1]) || 0), 0);
  const askTot = asks.slice(0, LEVELS).reduce((a, l) => a + (Number(l?.[1]) || 0), 0);
  const tot = bidTot + askTot;
  const mine = new Set(liveOrders().filter((o) => o.symbol === S.symbol.toUpperCase() && o.limitPx != null).map((o) => `${o.side}:${Number(o.limitPx)}`));

  const row = (lv, i, side) => {
    const px = lv?.[0], sz = lv?.[1];
    const style = tiers ? { background: tierBg(i) } : undefined;
    if (px == null) return <div key={i} className={`lvl ${side} empty ${tiers ? 'tier' : ''}`} style={style}><span className="px">—</span><span className="sz" /></div>;
    const own = mine.has(`${side === 'bid' ? 'BUY' : 'SELL'}:${Number(px)}`);
    return (
      <div key={i} className={`lvl ${side} ${i === 0 ? 'top' : ''} ${own ? 'mine' : ''} ${tiers ? 'tier' : ''}`} style={style}
        title={own ? 'You have a working order at this price' : undefined}>
        {!tiers && <span className="bar" style={{ width: `${Math.max(2, (100 * (Number(sz) || 0)) / maxSz)}%` }} />}
        {side === 'bid'
          ? (<><span className="sz">{fmtSize(sz)}</span><span className="px">{fmtPx(px)}</span></>)
          : (<><span className="px">{fmtPx(px)}</span><span className="sz">{fmtSize(sz)}</span></>)}
      </div>
    );
  };

  return (
    <section className="panel" data-hk="l2" style={{ position: 'relative' }}>
      <div className="panel-head">
        <div className="panel-title"><Layers size={14} /> Level 2</div>
        <span className="grow" />
        <span className="muted mono" style={{ fontSize: 11 }}>{S.symbol}</span>
        <button className={`btn sm icon ghost ${editing ? 'on' : ''}`} data-tier-toggle onClick={() => setEditing((v) => !v)} title="Level 2 colors"><Palette size={13} /></button>
      </div>
      {editing && <TierEditor onClose={() => setEditing(false)} />}
      <div className="book">
        <div className="book-quote">
          <div className="q"><span>Bid</span><b className="up">{fmtPx(bb) || '—'}</b></div>
          <div className="spread"><span>Spread</span>{spread != null ? spread.toFixed(spread < 0.01 ? 4 : 2) : '—'}</div>
          <div className="q ask"><span>Ask</span><b className="down">{fmtPx(ba) || '—'}</b></div>
        </div>
        <div style={{ paddingTop: 8 }}>
          <div className="pressure">
            <div className="b" style={{ width: `${tot ? (100 * bidTot) / tot : 50}%` }} />
            <div className="a" style={{ width: `${tot ? (100 * askTot) / tot : 50}%` }} />
          </div>
          <div className="pressure-lbl"><span>{fmtSize(bidTot)} bid</span><span>{tot ? `${((100 * bidTot) / tot).toFixed(0)}% / ${((100 * askTot) / tot).toFixed(0)}%` : ''}</span><span>{fmtSize(askTot)} ask</span></div>
        </div>
        <div className={`ladder ${tiers ? 'tiered' : ''}`}>
          <div className="ladder-col">
            <div className="ladder-head"><span>Size</span><span>Bid</span></div>
            {Array.from({ length: LEVELS }, (_, i) => row(bids[i], i, 'bid'))}
          </div>
          <div className="ladder-col">
            <div className="ladder-head"><span>Ask</span><span>Size</span></div>
            {Array.from({ length: LEVELS }, (_, i) => row(asks[i], i, 'ask'))}
          </div>
        </div>
      </div>
    </section>
  );
}
