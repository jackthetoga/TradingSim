import { useState } from 'react';
import { Briefcase, X, Inbox } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { T, liveOrders, effectiveType, markPx, cancelOrder, cancelAllOrders, flattenAll, dayRealizedTotal } from '../engine/trading.js';
import { settings } from '../engine/settings.js';
import { fmtPx, fmtPx4, fmtUsd, nsToEtHms } from '../engine/time.js';

const pnlCls = (v) => (v > 0 ? 'up' : v < 0 ? 'down' : '');

function Empty({ text }) {
  return <div className="empty"><Inbox size={26} />{text}</div>;
}

function Positions({ hide }) {
  const rows = Array.from(T.positions.entries()).filter(([, p]) => p && (p.shares !== 0 || p.realized));
  if (!rows.length) return <Empty text="No positions yet. Fills will show up here." />;
  return (
    <table className="table">
      <thead><tr><th>Symbol</th><th className="r">Shares</th><th className="r">Avg cost</th><th className="r">Mark</th><th className="r">Open P&amp;L</th><th className="r">Realized</th><th className="r">Fees</th></tr></thead>
      <tbody>
        {rows.map(([sym, p]) => {
          const m = markPx(sym);
          const open = p.shares && p.avgCost != null && m != null ? (m - p.avgCost) * p.shares : 0;
          return (
            <tr key={sym}>
              <td><span className="sym">{sym}</span></td>
              <td className={`r num ${p.shares > 0 ? 'up' : p.shares < 0 ? 'down' : ''}`}>{p.shares}</td>
              <td className="r num">{p.shares ? fmtPx4(p.avgCost) : '—'}</td>
              <td className="r num">{fmtPx(m) || '—'}</td>
              <td className={`r num ${hide ? 'muted' : pnlCls(open)}`}>{hide ? '•••' : fmtUsd(open, { sign: true })}</td>
              <td className={`r num ${hide ? 'muted' : pnlCls(p.realized)}`}>{hide ? '•••' : fmtUsd(p.realized || 0, { sign: true })}</td>
              <td className="r num muted">{fmtUsd(p.fees || 0)}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}

function Orders() {
  const rows = Array.from(T.orders.values()).slice().reverse();
  if (!rows.length) return <Empty text="No orders yet." />;
  return (
    <table className="table">
      <thead><tr><th>Time</th><th>ID</th><th>Side</th><th>Type</th><th className="r">Qty</th><th className="r">Filled</th><th className="r">Limit</th><th className="r">Stop</th><th>Status</th><th /></tr></thead>
      <tbody>
        {rows.map((o) => {
          const live = o.status === 'open' || o.status === 'partial';
          return (
            <tr key={o.id} style={{ opacity: live ? 1 : 0.55 }}>
              <td className="num muted">{o.ts_intent_ns != null ? nsToEtHms(o.ts_intent_ns) : '—'}</td>
              <td className="num">{o.id}</td>
              <td><span className={`side-pill ${o.side}`}>{o.side}</span></td>
              <td className="num">{o.type}{o.triggered ? ` → ${effectiveType(o)}` : ''}</td>
              <td className="r num">{o.qty}</td>
              <td className="r num">{o.filledQty}</td>
              <td className="r num">{o.limitPx != null ? fmtPx4(o.limitPx) : '—'}</td>
              <td className="r num">{o.stopPx != null ? fmtPx4(o.stopPx) : '—'}</td>
              <td className={o.status === 'rejected' ? 'down' : o.status === 'filled' ? 'up' : ''} style={{ textTransform: 'capitalize' }}>
                {o.status}{live && o.passive && o.queueAhead > 0 ? <span className="muted"> · q {o.queueAhead}</span> : ''}
              </td>
              <td className="r">{live && <button className="btn sm icon ghost danger" onClick={() => cancelOrder(o.id)} title="Cancel"><X size={12} /></button>}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}

function Fills({ hide }) {
  const rows = T.fills.slice().reverse();
  if (!rows.length) return <Empty text="No fills yet." />;
  return (
    <table className="table">
      <thead><tr><th>Time</th><th>Order</th><th>Symbol</th><th>Side</th><th className="r">Qty</th><th className="r">Price</th><th>Type</th><th className="r">Fee</th><th className="r">Realized</th></tr></thead>
      <tbody>
        {rows.map((f) => (
          <tr key={f.id}>
            <td className="num muted">{nsToEtHms(f.ts_ns)}</td>
            <td className="num">{f.orderId}</td>
            <td><span className="sym">{f.symbol}</span></td>
            <td><span className={`side-pill ${f.side}`}>{f.side}</span></td>
            <td className="r num">{f.qty}</td>
            <td className="r num">{fmtPx4(f.price)}</td>
            <td className="num muted">{f.type}</td>
            <td className="r num muted">{fmtUsd(f.fee || 0)}</td>
            <td className={`r num ${hide || f.realized == null ? 'muted' : pnlCls(f.realized)}`}>{f.realized == null ? '—' : hide ? '•••' : fmtUsd(f.realized, { sign: true })}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export default function Blotter() {
  useTopics('trading', 'market', 'settings');
  const [tab, setTab] = useState('positions');
  const hide = !!settings.hidePnl;
  const live = liveOrders().length;
  let open = 0;
  for (const [sym, p] of T.positions) {
    const m = markPx(sym);
    if (p?.shares && p.avgCost != null && m != null) open += (m - p.avgCost) * p.shares;
  }
  const realized = dayRealizedTotal();
  const fees = Array.from(T.positions.values()).reduce((a, p) => a + Number(p?.fees || 0), 0);
  const tabs = [['positions', 'Positions', null], ['orders', 'Orders', live || null], ['fills', 'Fills', T.fills.length || null]];

  return (
    <section className="panel">
      <div className="panel-head" style={{ paddingLeft: 4 }}>
        <div className="tabs" role="tablist">
          {tabs.map(([k, l, n]) => (
            <button key={k} role="tab" aria-selected={tab === k} className={`tab ${tab === k ? 'on' : ''}`} onClick={() => setTab(k)}>
              {k === 'positions' && <Briefcase size={13} />}{l}{n != null && <span className="count">{n}</span>}
            </button>
          ))}
        </div>
        <span className="grow" />
        <span className="pnl-pill">Open <b className={hide ? 'muted' : pnlCls(open)}>{hide ? '•••' : fmtUsd(open, { sign: true })}</b></span>
        <span className="pnl-pill">Realized <b className={hide ? 'muted' : pnlCls(realized)}>{hide ? '•••' : fmtUsd(realized, { sign: true })}</b></span>
        {fees > 0 && <span className="pnl-pill">Fees <b>{fmtUsd(fees)}</b></span>}
        <button className="btn sm" disabled={!live} onClick={cancelAllOrders} title="Cancel every working order">Cancel all</button>
        <button className="btn sm danger" onClick={flattenAll} title="Market out of every position">Flatten</button>
      </div>
      <div className="panel-body">
        {tab === 'positions' && <Positions hide={hide} />}
        {tab === 'orders' && <Orders />}
        {tab === 'fills' && <Fills hide={hide} />}
      </div>
    </section>
  );
}
