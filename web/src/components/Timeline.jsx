import { useState } from 'react';
import { useTopics } from '../engine/store.js';
import { S } from '../engine/state.js';
import { jumpToNs } from '../engine/replay.js';
import { nsToEtHms } from '../engine/time.js';

/** Scrubber: the label follows the thumb while dragging; the jump happens on release. */
export default function Timeline() {
  useTopics('clock', 'blind');
  const [drag, setDrag] = useState(null);
  const b = S.sessionBounds;
  const ns = S.playheadNs;
  const max = b ? Math.floor((b.endNs - b.startNs) / 1e9) : 0;
  const cur = b && ns != null ? Math.round((ns - b.startNs) / 1e9) : 0;
  const val = drag ?? cur;
  const pct = max > 0 ? Math.max(0, Math.min(100, (100 * val) / max)) : 0;

  const commit = async () => {
    if (drag == null || !b) return;
    const target = b.startNs + drag * 1e9;
    setDrag(null);
    await jumpToNs(target);
  };

  return (
    <div className="timeline">
      <span>{b ? nsToEtHms(b.startNs) : '--:--:--'}</span>
      <div className="tl-track">
        <div className="tl-rail"><div className="tl-fill" style={{ width: `${pct}%` }} /></div>
        {drag != null && b && <div className="tl-tip" style={{ left: `${pct}%` }}>{nsToEtHms(b.startNs + drag * 1e9)}</div>}
        <input
          type="range" min={0} max={max} step={1} value={val} disabled={!b} aria-label="Replay position"
          title={S.blindMode ? 'Blind mode: drag forward only' : ''}
          onChange={(e) => setDrag(Number(e.target.value))} onPointerUp={commit} onKeyUp={commit}
        />
      </div>
      <span>{b ? nsToEtHms(b.endNs) : '--:--:--'}</span>
      <span className="tl-pct">{b ? `${pct.toFixed(0)}%` : ''}</span>
    </div>
  );
}
