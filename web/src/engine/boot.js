import { bus } from './store.js';
import { showToast, setStatus } from './ui.js';
import { settings, initSettings } from './settings.js';
import { T, effectiveType } from './trading.js';
import { refreshMarkers } from './charts.js';
import { initHotkeys, handleKeydown } from './hotkeys.js';
import { loadCatalog } from './catalog.js';
import './news.js';
import './practice.js';
import './bot.js';
import './drills.js';

let audio = null;
function fillBeep(side) {
  if (!settings.fillSound) return;
  try {
    audio = audio || new (window.AudioContext || window.webkitAudioContext)();
    const o = audio.createOscillator();
    const g = audio.createGain();
    o.frequency.value = side === 'SELL' ? 520 : 880;
    g.gain.setValueAtTime(0.08, audio.currentTime);
    g.gain.exponentialRampToValueAtTime(0.0001, audio.currentTime + 0.15);
    o.connect(g).connect(audio.destination);
    o.start();
    o.stop(audio.currentTime + 0.16);
  } catch { /* audio unavailable */ }
}

/** One toast per order, updated in place as partial fills arrive. */
bus.on('fill', ({ order }) => {
  const own = T.fills.filter((f) => f.orderId === order.id);
  const q = own.reduce((a, f) => a + Number(f.qty || 0), 0);
  const avg = q ? own.reduce((a, f) => a + Number(f.qty) * Number(f.price), 0) / q : 0;
  const full = Number(order.filledQty) >= Number(order.qty);
  const msg = `${full ? 'Filled' : 'Partial'} ${order.side} ${full ? order.qty : `${order.filledQty}/${order.qty}`} ${order.symbol} @ ${avg.toFixed(4)}`;
  setStatus(msg);
  showToast(msg, { kind: order.side === 'SELL' ? 'sell' : 'buy', key: `fill-${order.id}`, sub: `${order.id} · ${effectiveType(order)}`, ttl: full ? 4000 : 6000 });
  fillBeep(order.side);
  refreshMarkers();
});
bus.on('trading-reset', refreshMarkers);

let booted = false;
export async function boot() {
  if (booted) return;
  booted = true;
  window.addEventListener('keydown', handleKeydown, true);
  await Promise.all([initSettings(), initHotkeys(), loadCatalog()]);
}
