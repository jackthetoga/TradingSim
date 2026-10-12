import { Layers } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { S } from '../engine/state.js';
import { liveOrders } from '../engine/trading.js';
import { fmtPx, fmtSize } from '../engine/time.js';

const LEVELS = 10;

export default function OrderBook() {
  useTopics('market', 'trading');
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
    if (px == null) return <div key={i} className={`lvl ${side} empty`}><span className="px">—</span><span className="sz" /></div>;
    const w = `${Math.max(2, (100 * (Number(sz) || 0)) / maxSz)}%`;
    const own = mine.has(`${side === 'bid' ? 'BUY' : 'SELL'}:${Number(px)}`);
    return (
      <div key={i} className={`lvl ${side} ${i === 0 ? 'top' : ''} ${own ? 'mine' : ''}`} title={own ? 'You have a working order at this price' : undefined}>
        <span className="bar" style={{ width: w }} />
        {side === 'bid'
          ? (<><span className="sz">{fmtSize(sz)}</span><span className="px">{fmtPx(px)}</span></>)
          : (<><span className="px">{fmtPx(px)}</span><span className="sz">{fmtSize(sz)}</span></>)}
      </div>
    );
  };

  return (
    <section className="panel" data-hk="l2">
      <div className="panel-head">
        <div className="panel-title"><Layers size={14} /> Level 2</div>
        <span className="grow" />
        <span className="muted mono" style={{ fontSize: 11 }}>{S.symbol}</span>
      </div>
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
        <div className="ladder">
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
