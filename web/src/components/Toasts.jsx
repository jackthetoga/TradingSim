import { ArrowUpRight, ArrowDownRight, AlertTriangle, Info, Bell } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { UI, dismissToast } from '../engine/ui.js';

const ICONS = { buy: ArrowUpRight, sell: ArrowDownRight, error: AlertTriangle, info: Info, warn: Bell };

export default function Toasts() {
  useTopics('toasts');
  return (
    <div className="toasts" aria-live="polite">
      {UI.toasts.map((t) => {
        const Icon = ICONS[t.kind] || Info;
        return (
          <div key={t.id} className={`toast ${t.kind}`} onClick={() => dismissToast(t.id)} role={t.kind === 'error' ? 'alert' : 'status'}>
            <span className="ic"><Icon size={14} /></span>
            <div style={{ minWidth: 0 }}>
              <div className="tx">{t.text}</div>
              {t.sub && <div className="sub">{t.sub}</div>}
            </div>
          </div>
        );
      })}
    </div>
  );
}
