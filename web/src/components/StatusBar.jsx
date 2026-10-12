import { useTopics } from '../engine/store.js';
import { UI, setErr } from '../engine/ui.js';
import { S } from '../engine/state.js';
import { HK } from '../engine/hotkeys.js';
import { P } from '../engine/practice.js';

export default function StatusBar() {
  useTopics('ui', 'replay', 'practice');
  return (
    <footer className="statusbar">
      <span className={`dot-ind ${!S.isPaused ? 'on' : ''}`} />
      <span className="msg">{UI.status || 'Ready'}</span>
      {UI.err && <span className="err" title="Click to dismiss" onClick={() => setErr('')}>{UI.err}</span>}
      <span className="grow" />
      {P.session && <span>Practice · {P.fillsPosted} fills</span>}
      <span>Hotkeys: <span className="mono">{HK.context}</span></span>
      <a href="/" title="Open the original single-file UI">Legacy UI</a>
    </footer>
  );
}
