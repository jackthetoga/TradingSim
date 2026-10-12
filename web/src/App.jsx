import { useEffect, useState } from 'react';
import { Group, Panel, Separator, useDefaultLayout } from 'react-resizable-panels';
import { boot } from './engine/boot.js';
import { bus } from './engine/store.js';
import { setHotkeyContext } from './engine/hotkeys.js';
import TopBar from './components/TopBar.jsx';
import Timeline from './components/Timeline.jsx';
import OrderBook from './components/OrderBook.jsx';
import Tape from './components/Tape.jsx';
import Charts from './components/Charts.jsx';
import Blotter from './components/Blotter.jsx';
import OrderTicket from './components/OrderTicket.jsx';
import Tools from './components/Tools.jsx';
import StatusBar from './components/StatusBar.jsx';
import Toasts from './components/Toasts.jsx';
import Settings from './components/Settings.jsx';

function Split({ id, orientation, children }) {
  const layout = useDefaultLayout({ id, storage: localStorage });
  return (
    <Group id={id} orientation={orientation} defaultLayout={layout.defaultLayout} onLayoutChanged={layout.onLayoutChanged}>
      {children}
    </Group>
  );
}

const VSep = () => <Separator className="sep v" />;
const HSep = () => <Separator className="sep h" />;

export default function App() {
  const [settingsOpen, setSettingsOpen] = useState(null);
  const [tool, setTool] = useState('news');

  useEffect(() => { boot(); }, []);
  useEffect(() => bus.on('focus-tool', (t) => setTool(t)), []);

  // Hotkey context follows whichever panel was last clicked.
  const onPointerDown = (e) => {
    const ctx = e.target?.closest?.('[data-hk]')?.getAttribute('data-hk');
    setHotkeyContext(ctx === 'chart' || ctx === 'tape' || ctx === 'l2' || ctx === 'entry' ? ctx : 'global');
  };

  return (
    <div className="app" onPointerDown={onPointerDown}>
      <TopBar onSettings={() => setSettingsOpen('trading')} onDrills={() => setTool('drills')} />
      <Timeline />
      <main className="workspace">
        <Split id="tsim-main" orientation="horizontal">
          <Panel id="left" defaultSize="21%" minSize={250}>
            <Split id="tsim-left" orientation="vertical">
              <Panel id="book" defaultSize="54%" minSize={180}><OrderBook /></Panel>
              <HSep />
              <Panel id="tape" defaultSize="46%" minSize={140}><Tape /></Panel>
            </Split>
          </Panel>
          <VSep />
          <Panel id="center" defaultSize="57%" minSize="30%">
            <Split id="tsim-center" orientation="vertical">
              <Panel id="charts" defaultSize="68%" minSize={220}><Charts /></Panel>
              <HSep />
              <Panel id="blotter" defaultSize="32%" minSize={120}><Blotter /></Panel>
            </Split>
          </Panel>
          <VSep />
          <Panel id="right" defaultSize="22%" minSize={280}>
            <Split id="tsim-right" orientation="vertical">
              <Panel id="ticket" defaultSize="52%" minSize={260}><OrderTicket /></Panel>
              <HSep />
              <Panel id="tools" defaultSize="48%" minSize={160}><Tools tool={tool} setTool={setTool} /></Panel>
            </Split>
          </Panel>
        </Split>
      </main>
      <StatusBar />
      <Toasts />
      {settingsOpen && <Settings initial={settingsOpen} onClose={() => setSettingsOpen(null)} />}
    </div>
  );
}
