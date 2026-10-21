import { Ticket, ChevronRight, ShieldAlert } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { S, bestBid, bestAsk, lastPx } from '../engine/state.js';
import { E, setEntry, setLmtFrom, needsLmt, needsStop, sendEntry, roundLmtField } from '../engine/entry.js';
import { T, buyingPowerEnabled, buyingPower, openBuyNotional, longNotional, dayRealizedTotal, markPx } from '../engine/trading.js';
import { settings } from '../engine/settings.js';
import { fmtPx, fmtUsd } from '../engine/time.js';

const TYPES = [['LMT', 'Limit'], ['MKT', 'Market'], ['STOP', 'Stop'], ['STOPLMT', 'Stop Lmt']];
const SIZES = [100, 500, 1000, 2500, 5000];

export default function OrderTicket() {
  useTopics('entry', 'market', 'trading', 'session', 'settings');
  const sym = S.symbol.toUpperCase();
  const last = lastPx();
  const open = S.sessionStats?.open;
  const chg = last != null && open ? ((last - open) / open) * 100 : null;
  const pos = T.positions.get(sym);
  const shares = Number(pos?.shares || 0);
  const mark = markPx(sym);
  const openPnl = shares && pos?.avgCost != null && mark != null ? (mark - pos.avgCost) * shares : 0;
  const realized = dayRealizedTotal();

  const qty = Math.floor(Number(E.shares) || 0);
  const px = needsLmt() ? Number(E.lmt) : needsStop() ? Number(E.stop) : (bestAsk() ?? last);
  const notional = Number.isFinite(px) && qty > 0 ? px * qty : null;
  const bpLeft = buyingPowerEnabled() ? buyingPower() - longNotional(sym) - openBuyNotional(sym) : null;
  const over = bpLeft != null && notional != null && notional > bpLeft;

  const onKey = (e) => {
    if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
      const field = e.currentTarget.name;
      const cur = Number(E[field]);
      if (!Number.isFinite(cur)) return;
      e.preventDefault();
      const step = field === 'shares' ? (e.shiftKey ? 1000 : 100) : (cur >= 1 ? 0.01 : 0.0001) * (e.shiftKey ? 10 : 1);
      const next = Math.max(0, cur + (e.key === 'ArrowUp' ? step : -step));
      setEntry({ [field]: field === 'shares' ? Math.round(next) : next.toFixed(cur >= 1 ? 2 : 4) });
    }
  };

  return (
    <section className="panel" data-hk="entry">
      <div className="panel-head">
        <div className="panel-title"><Ticket size={14} /> Order Entry</div>
        <span className="grow" />
        {shares !== 0 && <span className={`side-pill ${shares > 0 ? 'BUY' : 'SELL'}`}>{shares > 0 ? 'LONG' : 'SHORT'} {Math.abs(shares)}</span>}
      </div>
      <div className="panel-body">
        <div className="ticket">
          <div className="ticket-quote">
            <div>
              <div className="sym">{sym || '—'}</div>
              <div className="muted mono" style={{ fontSize: 11 }}>B {fmtPx(bestBid()) || '—'} · A {fmtPx(bestAsk()) || '—'}</div>
            </div>
            <div style={{ textAlign: 'right' }}>
              <div className="last">{fmtPx(last) || '—'}</div>
              <div className={`chg ${chg == null ? 'muted' : chg >= 0 ? 'up' : 'down'}`}>{chg == null ? 'from open' : `${chg >= 0 ? '+' : ''}${chg.toFixed(2)}% from open`}</div>
            </div>
          </div>

          <div className="seg" role="radiogroup" aria-label="Order type">
            {TYPES.map(([t, l]) => <button key={t} className={E.type === t ? 'on' : ''} onClick={() => setEntry({ type: t })}>{l}</button>)}
          </div>

          <div className="ticket-row">
            <label className="labeled">
              <span>Shares</span>
              <input className="field mono" name="shares" data-hk="entry" inputMode="numeric" value={E.shares}
                onChange={(e) => setEntry({ shares: e.target.value.replace(/[^\d]/g, '') })} onKeyDown={onKey} />
            </label>
            <label className="labeled">
              <span>{needsLmt() ? 'Limit' : needsStop() ? 'Stop' : 'Est. price'}</span>
              {needsLmt() ? (
                <input className="field mono" name="lmt" data-hk="entry" inputMode="decimal" value={E.lmt} placeholder="0.00"
                  onChange={(e) => setEntry({ lmt: e.target.value })} onBlur={() => { roundLmtField(); setEntry({}); }} onKeyDown={onKey} />
              ) : needsStop() ? (
                <input className="field mono" name="stop" data-hk="entry" inputMode="decimal" value={E.stop} placeholder="0.00"
                  onChange={(e) => setEntry({ stop: e.target.value })} onKeyDown={onKey} />
              ) : (
                <input className="field mono" readOnly value={fmtPx(px) || '—'} />
              )}
            </label>
          </div>

          {E.type === 'STOPLMT' && (
            <label className="labeled">
              <span>Stop trigger</span>
              <input className="field mono" name="stop" data-hk="entry" inputMode="decimal" value={E.stop} placeholder="0.00"
                onChange={(e) => setEntry({ stop: e.target.value })} onKeyDown={onKey} />
            </label>
          )}

          <div className="quick">
            {SIZES.map((n) => <button key={n} className={`btn sm ${qty === n ? 'on' : ''}`} onClick={() => setEntry({ shares: n })}>{n >= 1000 ? `${n / 1000}K` : n}</button>)}
          </div>
          {needsLmt() && (
            <div className="quick">
              {['bid', 'mid', 'ask', 'last'].map((k) => <button key={k} className="btn sm" onClick={() => setLmtFrom(k)} style={{ textTransform: 'capitalize' }}>{k}</button>)}
            </div>
          )}

          <div className="preview">
            <div><span>Notional</span><b className={over ? 'over' : ''}>{notional != null ? fmtUsd(notional) : '—'}</b></div>
            <div><span>Open P&amp;L</span><b className={settings.hidePnl ? 'muted' : openPnl > 0 ? 'up' : openPnl < 0 ? 'down' : ''}>{settings.hidePnl ? '•••' : fmtUsd(openPnl, { sign: true })}</b></div>
            <div><span>{bpLeft != null ? 'BP left' : 'Realized'}</span><b className={bpLeft != null ? '' : settings.hidePnl ? 'muted' : realized > 0 ? 'up' : realized < 0 ? 'down' : ''}>
              {bpLeft != null ? fmtUsd(bpLeft) : settings.hidePnl ? '•••' : fmtUsd(realized, { sign: true })}
            </b></div>
          </div>

          <div className="trade-btns">
            <button className="trade-btn buy" onClick={() => sendEntry('BUY')}>BUY<small>{qty || 0} {E.type}</small></button>
            <button className="trade-btn sell" onClick={() => sendEntry('SELL')}>SELL<small>{qty || 0} {E.type}</small></button>
          </div>
          <div className={`ticket-msg ${E.msgOk ? 'ok' : ''}`} role="status">
            {over && !E.msg ? <span className="warn"><ShieldAlert size={12} style={{ verticalAlign: -2 }} /> Exceeds buying power</span> : E.msg}
          </div>

          <details className="adv">
            <summary><ChevronRight size={12} /> Route &amp; display</summary>
            <div className="ticket-row">
              <label className="labeled"><span>Route</span>
                <input className="field mono" value={E.route} placeholder="SMRT" onChange={(e) => setEntry({ route: e.target.value.toUpperCase() })} />
              </label>
              <label className="labeled"><span>Display</span>
                <input className="field mono" value={E.display} inputMode="numeric" onChange={(e) => setEntry({ display: e.target.value.replace(/[^\d]/g, '') })} />
              </label>
            </div>
          </details>
        </div>
      </div>
    </section>
  );
}
