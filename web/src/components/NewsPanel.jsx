import { useState } from 'react';
import { Newspaper, EyeOff, Loader2, ExternalLink } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { N, safeHttpUrl } from '../engine/news.js';
import { nsToEtHms } from '../engine/time.js';

export default function NewsPanel() {
  useTopics('news');
  const [open, setOpen] = useState(null);
  if (N.state === 'loading') return <div className="empty"><Loader2 size={20} className="spin" />Loading headlines…</div>;
  if (N.state === 'blind') return <div className="empty"><EyeOff size={26} />News is hidden in blind mode: headlines would give the ticker away.</div>;
  if (N.state === 'error') return <div className="empty"><Newspaper size={26} />News failed to load.<span className="muted">{N.error}</span></div>;
  if (N.state === 'idle') return <div className="empty"><Newspaper size={26} />Load a session to see its news.</div>;
  if (N.state === 'empty') return <div className="empty"><Newspaper size={26} />No headlines for this day.</div>;

  const shown = N.items.slice(0, N.revealed).map((it, i) => ({ it, i })).reverse();
  const upcoming = N.items.length - N.revealed;
  if (!shown.length) {
    return <div className="empty"><Newspaper size={26} />No headlines yet.<span className="muted">{upcoming} will appear as the replay reaches them.</span></div>;
  }
  return (
    <div>
      {shown.map(({ it, i }) => {
        const url = safeHttpUrl(it.url);
        const key = it.id ?? `${it.ts_ns}-${i}`;
        return (
          <div key={key} className={`news-item ${i >= N.freshFrom ? 'fresh' : ''}`} onClick={() => setOpen(open === key ? null : key)}>
            <div className="news-meta">
              <span>{nsToEtHms(it.ts_ns)}</span>
              {it.source && <span>{it.source}</span>}
            </div>
            <div className="news-head">{it.headline || it.title}</div>
            {open === key && (
              <div className="news-body">
                {it.summary || it.body || <span className="muted">No summary.</span>}
                {url && <div style={{ marginTop: 6 }}><a href={url} target="_blank" rel="noopener noreferrer" onClick={(e) => e.stopPropagation()}>Open article <ExternalLink size={11} /></a></div>}
              </div>
            )}
          </div>
        );
      })}
      {upcoming > 0 && <div className="hint" style={{ padding: 12 }}>{upcoming} more headline{upcoming === 1 ? '' : 's'} later today.</div>}
    </div>
  );
}
