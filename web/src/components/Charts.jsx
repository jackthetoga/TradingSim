import { useEffect, useRef, useState } from 'react';
import { CandlestickChart, Plus, X, SlidersHorizontal, Loader2 } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { S } from '../engine/state.js';
import {
  charts, mountChart, unmountChart, refreshPriceLines, refreshMarkers, setIndicators, COLORS, hudTimeLabel,
} from '../engine/charts.js';
import { setChartTf, addChart, removeChart } from '../engine/replay.js';
import { OV } from '../engine/overlay.js';
import { TIMEFRAMES, fmtPx, fmtSize } from '../engine/time.js';
import { emit } from '../engine/store.js';

const IND = [
  { k: 'ema', label: 'EMA', color: COLORS.ema, period: 'ema' },
  { k: 'sma', label: 'SMA', color: COLORS.sma, period: 'sma' },
  { k: 'vwap', label: 'VWAP', color: COLORS.vwap },
  { k: 'macd', label: 'MACD', color: COLORS.macd },
];

function IndicatorPopover({ ch, onClose }) {
  const ref = useRef(null);
  const [p, setP] = useState(ch.periods);
  useEffect(() => {
    const onDown = (e) => { if (ref.current && !ref.current.contains(e.target) && !e.target.closest?.('[data-ind-toggle]')) onClose(); };
    window.addEventListener('mousedown', onDown);
    return () => window.removeEventListener('mousedown', onDown);
  }, [onClose]);
  const field = (k, label) => (
    <label className="labeled">
      <span>{label}</span>
      <input className="field sm mono" type="number" min={1} value={p[k]} onChange={(e) => setP({ ...p, [k]: e.target.value })}
        onBlur={() => setIndicators(ch, null, p)} onKeyDown={(e) => e.key === 'Enter' && setIndicators(ch, null, p)} />
    </label>
  );
  return (
    <div className="popover ind-pop" ref={ref}>
      <h4>Indicator periods</h4>
      {field('ema', 'EMA')}
      {field('sma', 'SMA')}
      {field('vwap', 'VWAP window (0 = session)')}
      {field('macdSignal', 'MACD signal')}
      {field('macdFast', 'MACD fast')}
      {field('macdSlow', 'MACD slow')}
    </div>
  );
}

function ChartCard({ ch, canRemove }) {
  useTopics(`chart:${ch.id}`, 'session');
  const tradingV = useTopics('trading');
  const host = useRef(null);
  const [indOpen, setIndOpen] = useState(false);

  useEffect(() => {
    mountChart(ch, host.current);
    refreshMarkers();
    return () => unmountChart(ch);
  }, [ch]);
  useEffect(() => { refreshPriceLines(ch); }, [ch, tradingV]);

  const h = ch.hudHover || ch.hud;
  const chg = h && h.o ? ((h.c - h.o) / h.o) * 100 : null;

  return (
    <div className="chart-card" data-hk="chart">
      <div className="chart-bar">
        <div className="seg">
          {TIMEFRAMES.map((tf) => (
            <button key={tf} className={ch.tf === tf ? 'on' : ''} onClick={() => ch.tf !== tf && setChartTf(ch, tf)}>{tf}</button>
          ))}
        </div>
        {IND.map((i) => (
          <button key={i.k} className={`chip ${ch.ind[i.k] ? 'on' : ''}`} style={{ color: ch.ind[i.k] ? i.color : undefined }}
            onClick={() => setIndicators(ch, { [i.k]: !ch.ind[i.k] })} title={`Toggle ${i.label}`}>
            <span className="dot" />{i.label}{i.period ? ` ${ch.periods[i.period]}` : ''}
          </button>
        ))}
        <span className="grow" />
        <button className="btn sm icon ghost" data-ind-toggle onClick={() => setIndOpen((o) => !o)} title="Indicator settings"><SlidersHorizontal size={13} /></button>
        {canRemove && <button className="btn sm icon ghost" onClick={() => removeChart(ch.id)} title="Remove chart"><X size={13} /></button>}
      </div>
      <div className="chart-host">
        <div className="tv" ref={host} />
        {h && (
          <div className="chart-hud">
            <span className="sym">{S.symbol}</span>
            <span>{hudTimeLabel(h.t)}</span>
            <span>O <b>{fmtPx(h.o)}</b></span>
            <span>H <b>{fmtPx(h.h)}</b></span>
            <span>L <b>{fmtPx(h.l)}</b></span>
            <span>C <b className={h.c >= h.o ? 'up' : 'down'}>{fmtPx(h.c)}</b></span>
            {chg != null && <span className={chg >= 0 ? 'up' : 'down'}>{chg >= 0 ? '+' : ''}{chg.toFixed(2)}%</span>}
            {h.v != null && <span>V <b>{fmtSize(h.v)}</b></span>}
          </div>
        )}
        {ch.loading && <div className="chart-loading"><Loader2 size={18} className="spin" /></div>}
        {!ch.loading && !ch.candles.length && (
          <div className="chart-loading"><div className="empty"><CandlestickChart size={30} />Load a session to see {ch.tf} bars.</div></div>
        )}
      </div>
      {indOpen && <IndicatorPopover ch={ch} onClose={() => setIndOpen(false)} />}
    </div>
  );
}

export default function Charts() {
  useTopics('charts', 'overlay');
  const list = Array.from(charts.values());
  const toggleMine = () => { OV.showMine = !OV.showMine; refreshMarkers(); emit('overlay'); };
  return (
    <section className="panel">
      <div className="panel-head">
        <div className="panel-title"><CandlestickChart size={14} /> Charts</div>
        <span className="grow" />
        <button className={`chip ${OV.showMine ? 'on' : ''}`} style={{ color: OV.showMine ? 'var(--accent-2)' : undefined }} onClick={toggleMine} title="Show my fills on the charts">
          <span className="dot" />My fills
        </button>
        <button className="btn sm" disabled={list.length >= 4} onClick={() => addChart('1s')} title="Add a chart (max 4)"><Plus size={13} />Chart</button>
      </div>
      <div className={`charts-grid n${list.length}`} style={{ flex: 1, minHeight: 0 }}>
        {list.map((ch) => <ChartCard key={ch.id} ch={ch} canRemove={list.length > 1} />)}
      </div>
    </section>
  );
}
