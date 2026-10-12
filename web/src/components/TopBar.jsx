import { useEffect, useMemo, useRef, useState } from 'react';
import {
  Play, Pause, ChevronsLeft, ChevronLeft, ChevronRight, ChevronsRight, SkipForward, Crosshair, EyeOff, Eye,
  GraduationCap, Settings as Gear, Search, Download,
} from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { S } from '../engine/state.js';
import { CAT, filterSessions } from '../engine/catalog.js';
import {
  SPEEDS, doLoad, togglePlay, jumpBySeconds, setSpeed, doSkipToEnd, doNextSetup, startBlindDay, exitBlindDay,
  setSession, openSession,
} from '../engine/replay.js';
import { startPracticeSession } from '../engine/practice.js';
import { D, drillActive, finishDrill } from '../engine/drills.js';
import { nsToEt } from '../engine/time.js';

function Logo() {
  return (
    <div className="brand-mark">
      <svg width="18" height="18" viewBox="0 0 32 32" fill="none">
        <path d="M5 22l7-8 5 4 10-11" stroke="#37d3a2" strokeWidth="3.2" strokeLinecap="round" strokeLinejoin="round" />
        <circle cx="27" cy="7" r="2.6" fill="#7aa9ff" />
      </svg>
    </div>
  );
}

function SessionPicker() {
  useTopics('catalog', 'session', 'blind');
  const [open, setOpen] = useState(false);
  const [q, setQ] = useState('');
  const [active, setActive] = useState(0);
  const [sort, setSort] = useState('newest');
  const wrap = useRef(null);
  const input = useRef(null);
  const list = useRef(null);
  const shown = useMemo(() => (open ? filterSessions(CAT.items, q, sort).slice(0, 300) : []), [open, q, sort, CAT.items]);

  useEffect(() => {
    const onKey = (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k' && !S.blindMode) { e.preventDefault(); setOpen(true); }
    };
    const onDown = (e) => { if (wrap.current && !wrap.current.contains(e.target)) setOpen(false); };
    window.addEventListener('keydown', onKey);
    window.addEventListener('mousedown', onDown);
    return () => { window.removeEventListener('keydown', onKey); window.removeEventListener('mousedown', onDown); };
  }, []);
  useEffect(() => { if (open) { setQ(''); setActive(0); setTimeout(() => input.current?.focus(), 0); } }, [open]);
  useEffect(() => { list.current?.querySelector('.active')?.scrollIntoView({ block: 'nearest' }); }, [active]);

  const choose = (it) => {
    if (!it) return;
    setOpen(false);
    openSession(it.symbol, it.day, it.ts);
  };
  const onKeyDown = (e) => {
    if (e.key === 'ArrowDown') { setActive((a) => Math.min(shown.length - 1, a + 1)); e.preventDefault(); }
    else if (e.key === 'ArrowUp') { setActive((a) => Math.max(0, a - 1)); e.preventDefault(); }
    else if (e.key === 'Enter') { choose(shown[Math.max(0, active)]); e.preventDefault(); }
    else if (e.key === 'Escape') { setOpen(false); e.preventDefault(); }
  };

  return (
    <div ref={wrap} style={{ position: 'relative' }}>
      <button className="session-btn" onClick={() => setOpen((o) => !o)} disabled={S.blindMode} title="Browse sessions (⌘K)">
        <Search size={15} color="var(--muted)" />
        <div style={{ display: 'flex', flexDirection: 'column', lineHeight: 1.1 }}>
          <span className="session-sym">{S.symbol || '—'}</span>
          <span className="session-day">{S.day}</span>
        </div>
        <span className="grow" />
        <span className="kbd">⌘K</span>
      </button>
      {open && (
        <div className="popover palette" role="dialog" aria-label="Sessions">
          <div className="palette-search">
            <Search size={16} color="var(--muted)" />
            <input
              ref={input} value={q} placeholder={CAT.state === 'loading' ? 'Scanning sessions…' : `Search ${CAT.items.length} sessions — symbol or date`}
              onChange={(e) => { setQ(e.target.value); setActive(0); }} onKeyDown={onKeyDown} spellCheck={false}
            />
          </div>
          <div className="palette-head">
            <span>{shown.length} of {CAT.items.length}</span>
            <span className="grow" />
            <div className="seg">
              <button className={sort === 'newest' ? 'on' : ''} onClick={() => setSort('newest')}>Newest</button>
              <button className={sort === 'symbol' ? 'on' : ''} onClick={() => setSort('symbol')}>Symbol</button>
            </div>
          </div>
          <div className="palette-list" ref={list} role="listbox">
            {shown.length === 0 && <div className="palette-empty">{CAT.state === 'loading' ? 'Scanning…' : `No sessions match “${q}”.`}</div>}
            {shown.map((it, i) => (
              <div
                key={it.id} role="option" aria-selected={i === active} className={`palette-item ${i === active ? 'active' : ''}`}
                onMouseEnter={() => setActive(i)} onMouseDown={(e) => { e.preventDefault(); choose(it); }}
              >
                <span className="sym sym-badge">{it.symbol}</span>
                <span className="day">{it.day}</span>
                <span className="time">{String(it.ts).slice(11, 16)}</span>
              </div>
            ))}
          </div>
        </div>
      )}
    </div>
  );
}

function SessionFields() {
  useTopics('session', 'blind', 'replay');
  const locked = S.blindMode;
  const onEnter = (e) => { if (e.key === 'Enter' && !locked) { e.preventDefault(); doLoad(); } };
  return (
    <div className="tb-group">
      <input className="field mono" style={{ width: 78, textTransform: 'uppercase', fontWeight: 700 }} value={S.symbol} readOnly={locked}
        onChange={(e) => setSession({ symbol: e.target.value })} onKeyDown={onEnter} aria-label="Symbol" spellCheck={false} />
      <input className="field" type="date" value={S.day} readOnly={locked} onChange={(e) => setSession({ day: e.target.value })} onKeyDown={onEnter} aria-label="Date" />
      <input className="field" type="time" step="1" value={S.time} readOnly={locked} onChange={(e) => setSession({ time: e.target.value })} onKeyDown={onEnter} aria-label="Time (ET)" />
      <button className="btn primary" onClick={() => doLoad()} disabled={locked || S.loading} title="Load this symbol at this date and time (Enter)">
        <Download size={14} /> Load
      </button>
    </div>
  );
}

function Transport() {
  useTopics('replay', 'blind');
  const playing = !S.isPaused;
  return (
    <div className="tb-group">
      <div className="transport" role="group" aria-label="Playback">
        <button className="btn skip5" disabled={S.blindMode} onClick={() => jumpBySeconds(-300)} title="Back 5 minutes (Alt+Shift+←)"><ChevronsLeft size={14} />5m</button>
        <button className="btn" disabled={S.blindMode} onClick={() => jumpBySeconds(-60)} title="Back 1 minute (Alt+←)"><ChevronLeft size={14} />1m</button>
        <button className={`play-btn ${playing ? 'playing' : ''}`} onClick={() => togglePlay()} title="Play / pause (Space)" aria-label={playing ? 'Pause' : 'Play'} aria-pressed={playing}>
          {playing ? <Pause size={17} fill="#fff" /> : <Play size={17} fill="#fff" style={{ marginLeft: 2 }} />}
        </button>
        <button className="btn" onClick={() => jumpBySeconds(60)} title="Forward 1 minute (Alt+→)">1m<ChevronRight size={14} /></button>
        <button className="btn skip5" onClick={() => jumpBySeconds(300)} title="Forward 5 minutes (Alt+Shift+→)">5m<ChevronsRight size={14} /></button>
      </div>
      <div className="seg tb-speed" title="Replay speed ([ slower, ] faster)">
        {SPEEDS.map((s) => (
          <button key={s} className={Number(S.speed) === s ? 'on' : ''} onClick={() => setSpeed(s)}>{s}x</button>
        ))}
      </div>
      <select className="field tb-speed-compact mono" value={S.speed} onChange={(e) => setSpeed(e.target.value)} aria-label="Replay speed">
        {SPEEDS.map((s) => <option key={s} value={s}>{s}x</option>)}
      </select>
    </div>
  );
}

function Actions({ onSettings, onDrills }) {
  useTopics('blind', 'drills', 'replay');
  const inDrill = drillActive() && S.blindAlias === D.drill?.view?.alias;
  const onBlind = () => {
    if (inDrill) { if (window.confirm('Exiting blind ends the drill. Grade it now?')) finishDrill(); return; }
    if (S.blindMode) exitBlindDay(true);
    else startBlindDay(startPracticeSession);
  };
  return (
    <div className="tb-group tb-actions">
      <button className="btn" onClick={() => doSkipToEnd()} disabled={S.blindMode} title="Jump to the last timestamp in the data"><SkipForward size={14} /><span className="lbl">End</span></button>
      <button className="btn" onClick={() => doNextSetup()} title="Jump to ~90s before the next setup detected by the newest bot run (N)"><Crosshair size={14} /><span className="lbl">Next setup</span></button>
      <button className={`btn ${S.blindMode ? 'warn-on' : ''}`} onClick={onBlind} title={S.blindMode ? 'Exit blind mode and reveal the day' : 'Load a random practice day with the ticker and date hidden'}>
        {S.blindMode ? <Eye size={14} /> : <EyeOff size={14} />}<span className="lbl">{S.blindMode ? 'Exit blind' : 'Blind day'}</span>
      </button>
      <button className="btn" onClick={onDrills} title="Skill drills"><GraduationCap size={14} /><span className="lbl">Drills</span></button>
      <button className="btn icon ghost" onClick={onSettings} title="Settings"><Gear size={16} /></button>
    </div>
  );
}

function Clock() {
  useTopics('clock', 'replay', 'blind');
  const ns = S.playheadNs;
  const s = ns != null ? nsToEt(ns) : null;
  return (
    <div className="tb-group" style={{ gap: 12 }}>
      {S.blindMode && <span className="badge blind">Blind · {S.blindAlias}</span>}
      <span className={`badge state ${!S.isPaused ? 'live' : ''}`}>{S.loading ? 'Loading' : S.isPaused ? 'Paused' : `Live ${S.speed}x`}</span>
      <div className="clock" aria-label="Replay time">
        <span className="clock-t">{s ? s.slice(11) : '--:--:--'}</span>
        <span className="clock-d">{s ? `${s.slice(0, 10)} · ET` : 'NO SESSION'}</span>
      </div>
    </div>
  );
}

export default function TopBar({ onSettings, onDrills }) {
  return (
    <header className="topbar" role="toolbar" aria-label="Replay controls">
      <div className="brand">
        <Logo />
        <div className="brand-text">
          <div className="brand-name">TradingSim</div>
          <div className="brand-sub">Replay</div>
        </div>
      </div>
      <span className="tb-sep" />
      <SessionPicker />
      <SessionFields />
      <span className="tb-sep" />
      <Transport />
      <span className="grow" />
      <Actions onSettings={onSettings} onDrills={onDrills} />
      <span className="tb-sep" />
      <Clock />
    </header>
  );
}
