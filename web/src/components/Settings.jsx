import { useEffect, useState } from 'react';
import { SlidersHorizontal, Keyboard, Terminal, Info, X, Plus, Trash2, RotateCcw, Check } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { settings, updateSettings, resetSettings } from '../engine/settings.js';
import {
  HK, HK_CONTEXTS, allCommands, commandLabel, unbindHotkey, resetHotkeys, startRecording, saveCommands, newCommandId,
} from '../engine/hotkeys.js';
import { postJson } from '../engine/config.js';

function Toggle({ k, label }) {
  return <label className="check"><input type="checkbox" checked={!!settings[k]} onChange={(e) => updateSettings({ [k]: e.target.checked })} />{label}</label>;
}

function Num({ k, label, step = 1, disabled }) {
  const [v, setV] = useState(String(settings[k]));
  useEffect(() => setV(String(settings[k])), [settings[k]]);
  return (
    <label className="labeled">
      <span>{label}</span>
      <input className="field mono" type="number" min={0} step={step} value={v} disabled={disabled}
        onChange={(e) => setV(e.target.value)} onBlur={() => updateSettings({ [k]: Number(v) })}
        onKeyDown={(e) => e.key === 'Enter' && updateSettings({ [k]: Number(v) })} />
    </label>
  );
}

function TradingTab() {
  useTopics('settings');
  return (
    <div className="form-grid">
      <div className="form-section">Account &amp; risk</div>
      <Toggle k="buyingPowerEnabled" label="Enforce buying power" />
      <Num k="buyingPower" label="Buying power ($)" step={100} disabled={!settings.buyingPowerEnabled} />
      <Toggle k="maxDailyLossEnabled" label="Daily max loss lockout" />
      <Num k="maxDailyLoss" label="Max daily loss ($)" step={10} disabled={!settings.maxDailyLossEnabled} />
      <Toggle k="allowShorting" label="Allow shorting" />
      <div />
      <div className="form-section">Execution realism</div>
      <Toggle k="latencyEnabled" label="Routing latency" />
      <Num k="latencyMs" label="Latency (ms)" step={10} disabled={!settings.latencyEnabled} />
      <Toggle k="slippageEnabled" label="Slippage past visible depth" />
      <Num k="slippageTicks" label="Slippage ticks" disabled={!settings.slippageEnabled} />
      <div className="form-section">Fees</div>
      <Toggle k="feesEnabled" label="Charge commissions &amp; regulatory fees" />
      <Num k="commissionPerShare" label="Commission / share" step={0.0001} disabled={!settings.feesEnabled} />
      <Num k="minCommission" label="Min commission" step={0.01} disabled={!settings.feesEnabled} />
      <Num k="secFeeRate" label="SEC fee rate (sells)" step={0.0000001} disabled={!settings.feesEnabled} />
      <Num k="tafPerShare" label="FINRA TAF / share (sells)" step={0.000001} disabled={!settings.feesEnabled} />
      <Num k="tafMaxPerOrder" label="TAF cap / fill" step={0.01} disabled={!settings.feesEnabled} />
      <div className="form-section">Display</div>
      <Toggle k="hidePnl" label="Hide P&amp;L while trading" />
      <Toggle k="fillSound" label="Beep on fills" />
      <div className="form-section" style={{ borderBottom: 0 }} />
      <div><button className="btn" onClick={() => window.confirm('Reset all trading settings to defaults?') && resetSettings()}><RotateCcw size={13} />Reset to defaults</button></div>
    </div>
  );
}

function HotkeysTab() {
  useTopics('hotkeys');
  const [ctx, setCtx] = useState('global');
  const [cmd, setCmd] = useState('trade.buy');
  const binds = Object.entries(HK.bindings[ctx] || {}).sort((a, b) => commandLabel(a[1].cmd).localeCompare(commandLabel(b[1].cmd)));
  return (
    <div className="stack">
      <div className="row">
        <div className="seg">
          {HK_CONTEXTS.map((c) => <button key={c} className={ctx === c ? 'on' : ''} onClick={() => setCtx(c)}>{c === 'l2' ? 'Level 2' : c[0].toUpperCase() + c.slice(1)}</button>)}
        </div>
      </div>
      <div className="hint">Panel bindings apply while that panel was clicked last; global bindings apply everywhere.</div>
      <table className="table">
        <thead><tr><th>Command</th><th>Keys</th><th /></tr></thead>
        <tbody>
          {binds.length === 0 && <tr><td colSpan={3} className="muted">No bindings in this context.</td></tr>}
          {binds.map(([chord, b]) => (
            <tr key={chord}>
              <td>{commandLabel(b.cmd)}</td>
              <td><span className="chord">{chord}</span></td>
              <td className="r"><button className="btn sm icon ghost danger" onClick={() => unbindHotkey(ctx, chord)} title="Remove"><X size={12} /></button></td>
            </tr>
          ))}
        </tbody>
      </table>
      <div className="row">
        <select className="field" style={{ flex: 1 }} value={cmd} onChange={(e) => setCmd(e.target.value)}>
          {allCommands().map((c) => <option key={c.id} value={c.id}>{c.label}</option>)}
        </select>
        <button className="btn primary" onClick={() => startRecording(ctx, cmd)}><Keyboard size={13} />Record keys</button>
        <button className="btn" onClick={() => window.confirm('Reset every hotkey to defaults?') && resetHotkeys()}><RotateCcw size={13} />Defaults</button>
      </div>
      {HK.recording && (
        <div className="recording"><div>
          <div style={{ fontSize: 15, fontWeight: 600 }}>Press the key combination</div>
          <div className="hint" style={{ marginTop: 6 }}>for “{commandLabel(HK.recording.cmd)}” ({HK.recording.context}) · Esc to cancel</div>
        </div></div>
      )}
    </div>
  );
}

function CommandsTab() {
  useTopics('hotkeys');
  const [sel, setSel] = useState(HK.commands[0]?.id || null);
  const [check, setCheck] = useState(null);
  const cur = HK.commands.find((c) => c.id === sel);
  const update = (patch) => { Object.assign(cur, patch); setCheck(null); saveCommands(); };
  const add = () => {
    const c = { id: newCommandId(), name: 'New command', script: 'Price=Ask+0.05;\nShare=100;\nBUY' };
    HK.commands.push(c);
    saveCommands();
    setSel(c.id);
  };
  const del = () => {
    if (!cur || !window.confirm(`Delete “${cur.name}”?`)) return;
    HK.commands = HK.commands.filter((c) => c.id !== cur.id);
    saveCommands();
    setSel(HK.commands[0]?.id || null);
  };
  const validate = async () => {
    const r = await postJson('/api/commands/validate', { script: cur?.script || '' }).catch(() => null);
    setCheck(r?.data || { ok: false, errors: [{ message: 'Validation request failed' }] });
  };
  return (
    <div style={{ display: 'grid', gridTemplateColumns: '200px 1fr', gap: 14, height: '100%' }}>
      <div className="stack" style={{ gap: 4 }}>
        {HK.commands.map((c) => (
          <button key={c.id} className={`nav-item ${sel === c.id ? 'on' : ''}`} onClick={() => { setSel(c.id); setCheck(null); }}>{c.name || c.id}</button>
        ))}
        <button className="btn sm" onClick={add} style={{ marginTop: 6 }}><Plus size={12} />New command</button>
      </div>
      {cur ? (
        <div className="stack">
          <label className="labeled"><span>Name</span><input className="field" value={cur.name} onChange={(e) => update({ name: e.target.value })} /></label>
          <label className="labeled"><span>DAS script</span>
            <textarea className="field mono" rows={9} value={cur.script} spellCheck={false} onChange={(e) => update({ script: e.target.value })} />
          </label>
          <div className="row">
            <button className="btn" onClick={validate}><Check size={13} />Validate</button>
            <button className="btn danger" onClick={del}><Trash2 size={13} />Delete</button>
            <span className="grow" />
            <span className="hint">Bind it under Hotkeys as “{cur.name}”.</span>
          </div>
          {check && (check.ok
            ? <div className="callout blue">Script looks valid.</div>
            : <div className="callout">{(check.errors || []).map((e, i) => <div key={i}>{e.line ? `Line ${e.line}: ` : ''}{e.message}</div>)}</div>)}
          <div className="hint">
            Variables: Ask, Bid, Last, Hi, Lo, Open, Pcl, Pos, CostBasis, BuyPower, Share, Price, StopPrice, Route, StopType, $globals.
            Statements end with <span className="mono">;</span> — e.g. <span className="mono">Price=Bid-0.01; Share=Pos; SELL</span>.
          </div>
        </div>
      ) : <div className="empty"><Terminal size={26} />No DAS commands yet.</div>}
    </div>
  );
}

function AboutTab() {
  return (
    <div className="stack">
      <div className="card">
        <h4>TradingSim replay</h4>
        <div className="hint">Replays recorded MBP-10 books and trades with simulated execution: latency, depth-limited sweeps, passive queue position, fees and risk gates are all modelled.</div>
      </div>
      <div className="card">
        <h4>Shortcuts</h4>
        <ul className="clean">
          <li><span className="chord">⌘K</span> session picker</li>
          <li><span className="chord">Space</span> play / pause · <span className="chord">[</span> <span className="chord">]</span> speed</li>
          <li><span className="chord">Alt+←/→</span> ±1 minute · add <span className="chord">Shift</span> for 5 minutes</li>
          <li><span className="chord">N</span> next setup · <span className="chord">Shift+B</span>/<span className="chord">Shift+S</span> buy / sell</li>
          <li>In the ticket: <span className="chord">Enter</span> buy, <span className="chord">Shift+Enter</span> sell, <span className="chord">↑/↓</span> nudge fields</li>
        </ul>
      </div>
      <div className="hint">Settings, hotkeys and commands are saved to <span className="mono">Configs/</span> and shared with the legacy UI at <a href="/" style={{ color: 'var(--accent-2)' }}>/</a>.</div>
    </div>
  );
}

const TABS = [
  ['trading', 'Trading', SlidersHorizontal, TradingTab],
  ['hotkeys', 'Hotkeys', Keyboard, HotkeysTab],
  ['commands', 'Commands', Terminal, CommandsTab],
  ['about', 'About', Info, AboutTab],
];

export default function Settings({ initial = 'trading', onClose }) {
  const [tab, setTab] = useState(initial);
  useEffect(() => {
    const onKey = (e) => { if (e.key === 'Escape' && !HK.recording && !e.defaultPrevented) onClose(); };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [onClose]);
  const [, title, , Body] = TABS.find((t) => t[0] === tab);
  return (
    <div className="modal-back" onMouseDown={(e) => e.target === e.currentTarget && onClose()}>
      <div className="modal" role="dialog" aria-modal="true" aria-label="Settings">
        <nav className="modal-nav">
          <h3>Settings</h3>
          {TABS.map(([k, l, Icon]) => (
            <button key={k} className={`nav-item ${tab === k ? 'on' : ''}`} onClick={() => setTab(k)}><Icon size={14} />{l}</button>
          ))}
        </nav>
        <div className="modal-main">
          <div className="modal-head">
            <h2>{title}</h2>
            <button className="btn icon ghost" onClick={onClose} aria-label="Close"><X size={16} /></button>
          </div>
          <div className="modal-body"><Body /></div>
        </div>
      </div>
    </div>
  );
}
