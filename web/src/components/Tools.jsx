import { Newspaper, Target, Bot, GraduationCap } from 'lucide-react';
import { useTopics } from '../engine/store.js';
import { N } from '../engine/news.js';
import { P } from '../engine/practice.js';
import { D, drillActive } from '../engine/drills.js';
import NewsPanel from './NewsPanel.jsx';
import PracticePanel from './PracticePanel.jsx';
import BotPanel from './BotPanel.jsx';
import DrillsPanel from './DrillsPanel.jsx';

export default function Tools({ tool, setTool }) {
  useTopics('news', 'practice', 'drills');
  const tabs = [
    ['news', 'News', Newspaper, N.revealed || null],
    ['practice', 'Practice', Target, P.session ? '●' : null],
    ['bot', 'Bot', Bot, null],
    ['drills', 'Drills', GraduationCap, drillActive() ? (D.drill?.pausedCp ? '!' : '●') : null],
  ];
  return (
    <section className="panel">
      <div className="panel-head" style={{ paddingLeft: 4 }}>
        <div className="tabs" role="tablist">
          {tabs.map(([k, l, Icon, n]) => (
            <button key={k} role="tab" aria-selected={tool === k} className={`tab ${tool === k ? 'on' : ''}`} onClick={() => setTool(k)}>
              <Icon size={13} />{l}{n != null && <span className="count">{n}</span>}
            </button>
          ))}
        </div>
      </div>
      <div className="panel-body">
        {tool === 'news' && <NewsPanel />}
        {tool === 'practice' && <PracticePanel />}
        {tool === 'bot' && <BotPanel />}
        {tool === 'drills' && <DrillsPanel />}
      </div>
    </section>
  );
}
