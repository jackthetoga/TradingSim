import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTradingCore } from './helpers/load.mjs';

const GEOM = ['_fitRectToBounds', '_rectOutside', '_tileRects', '_presetRects'];
const GEOM_CONSTS = ['WIN_MIN_W', 'WIN_MIN_H', 'WIN_TITLE_H'];

function geom() {
  return loadTradingCore(GEOM, { consts: GEOM_CONSTS });
}

const inside = (r, W, H) => r.x >= 0 && r.y >= 0 && r.x + r.w <= W && r.y + r.h <= H;

// ---------------- keeping windows on screen ----------------

test('a window saved past the right edge of a smaller monitor is detected and pulled fully inside', () => {
  const sb = geom();
  const settings = { x: 2703, y: 863, w: 736, h: 420 }; // Settings in the real saved layout
  assert.equal(sb._rectOutside(settings, 1920, 1000), true);
  const r = sb._fitRectToBounds(settings, 1920, 1000);
  assert.ok(inside(r, 1920, 1000), JSON.stringify(r));
  assert.equal(r.w, 736);
  assert.equal(r.h, 420);
});

test('a window hanging past any edge counts as outside; one fully in view does not', () => {
  const sb = geom();
  assert.equal(sb._rectOutside({ x: 626, y: 1094, w: 736, h: 220 }, 1920, 1000), true);
  assert.equal(sb._rectOutside({ x: 1109, y: 681, w: 622, h: 360 }, 1920, 1000), true); // BUY/SELL cut off
  assert.equal(sb._rectOutside({ x: -300, y: 10, w: 500, h: 300 }, 1920, 1000), true);
  assert.equal(sb._rectOutside({ x: 10, y: 10, w: 500, h: 300 }, 1920, 1000), false);
  assert.equal(sb._rectOutside({ x: 0, y: 0, w: 1920, h: 1000 }, 1920, 1000), false);
});

test('a window bigger than the workspace is shrunk to fit, but never below the minimum size', () => {
  const sb = geom();
  const r = sb._fitRectToBounds({ x: 0, y: 0, w: 5000, h: 3000 }, 1200, 700);
  assert.deepEqual({ ...r }, { x: 0, y: 0, w: 1200, h: 700 });
  const tiny = sb._fitRectToBounds({ x: 50, y: 50, w: 10, h: 10 }, 1200, 700);
  assert.equal(tiny.w, 260);
  assert.equal(tiny.h, 200);
});

// ---------------- tiling and presets ----------------

test('tiling fills the region without overlap and keeps every tile on screen', () => {
  const sb = geom();
  for (const n of [1, 2, 3, 5, 13]) {
    const rects = sb._tileRects(n, { x: 0, y: 0, w: 1920, h: 1000 }, 6);
    assert.equal(rects.length, n);
    for (const r of rects) assert.ok(inside(r, 1920, 1000), `${n}: ${JSON.stringify(r)}`);
    for (let i = 0; i < n; i++) {
      for (let j = i + 1; j < n; j++) {
        const a = rects[i], b = rects[j];
        const overlap = a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;
        assert.equal(overlap, false, `${n}: tiles ${i} and ${j} overlap`);
      }
    }
  }
  assert.equal(sb._tileRects(0, { x: 0, y: 0, w: 100, h: 100 }).length, 0);
});

test('the trading preset places every trading window and chart inside the workspace', () => {
  const sb = geom();
  const p = sb._presetRects('trading', 1920, 1000, 2);
  assert.deepEqual(Object.keys(p.windows).sort(), ['entry', 'l2', 'orders', 'positions', 'tape']);
  assert.equal(p.charts.length, 2);
  for (const r of [...Object.values(p.windows), ...p.charts]) assert.ok(inside(r, 1920, 1000), JSON.stringify(r));
});

test('the review preset gives the charts the larger share of the screen', () => {
  const sb = geom();
  const p = sb._presetRects('review', 1920, 1000, 3);
  assert.deepEqual(Object.keys(p.windows).sort(), ['bot', 'history']);
  assert.equal(p.charts.length, 3);
  const chartRight = Math.max(...p.charts.map((r) => r.x + r.w));
  assert.ok(chartRight <= p.windows.bot.x);
  assert.ok(chartRight > 1920 / 2);
});

// ---------------- date + time fields ----------------

test('an ET stamp splits into the date picker and a zero-padded HH:MM:SS time', () => {
  const sb = loadTradingCore(['_splitEtStamp']);
  assert.deepEqual({ ...sb._splitEtStamp('2026-01-05 09:30:00') }, { day: '2026-01-05', time: '09:30:00' });
  assert.deepEqual({ ...sb._splitEtStamp('2026-09-22 7:10') }, { day: '2026-09-22', time: '07:10:00' });
  assert.deepEqual({ ...sb._splitEtStamp('2026-09-22T16:00:05') }, { day: '2026-09-22', time: '16:00:05' });
  assert.deepEqual({ ...sb._splitEtStamp('2026-09-22') }, { day: '2026-09-22', time: '00:00:00' });
  assert.equal(sb._splitEtStamp('garbage'), null);
});

// ---------------- playback ----------------

test('speed steps through the menu and stops at either end', () => {
  const sb = loadTradingCore(['_stepSpeed']);
  const opts = ['0.5', '1', '2', '5', '10', '30', '60'];
  assert.equal(sb._stepSpeed(opts, '1', 1), 2);
  assert.equal(sb._stepSpeed(opts, '1', -1), 0.5);
  assert.equal(sb._stepSpeed(opts, '60', 1), 60);
  assert.equal(sb._stepSpeed(opts, '0.5', -1), 0.5);
  assert.equal(sb._stepSpeed(opts, '3', 1), 10); // off-menu value snaps to the next option up
});

test('jumps are clamped to the session and blind mode refuses to go back', () => {
  const sb = loadTradingCore(['_jumpTarget']);
  const b = { startNs: 1000e9, endNs: 2000e9 };
  assert.equal(sb._jumpTarget(1500e9, 1560e9, b, false), 1560e9);
  assert.equal(sb._jumpTarget(1500e9, 900e9, b, false), 1000e9);
  assert.equal(sb._jumpTarget(1500e9, 9999e9, b, false), 2000e9);
  assert.equal(sb._jumpTarget(1500e9, 1440e9, b, true), null);
  assert.equal(sb._jumpTarget(1500e9, 1560e9, b, true), 1560e9);
  assert.equal(sb._jumpTarget(1500e9, NaN, b, false), null);
});

// ---------------- session search ----------------

test('session search matches every term and sorts newest-first or by symbol', () => {
  const sb = loadTradingCore(['_filterSessions']);
  const items = [
    { symbol: 'NCT', day: '2026-09-22', ts: '2026-09-22 07:10:00', label: 'NCT 2026-09-22 7:10' },
    { symbol: 'LHSW', day: '2026-09-22', ts: '2026-09-22 08:00:00', label: 'LHSW 2026-09-22 8:00' },
    { symbol: 'MNTS', day: '2026-01-05', ts: '2026-01-05 07:00:00', label: 'MNTS 2026-01-05 7:00' },
    { symbol: 'NCT', day: '2026-03-02', ts: '2026-03-02 07:00:00', label: 'NCT 2026-03-02 7:00' },
  ];
  assert.deepEqual(sb._filterSessions(items, 'nct', 'newest').map((i) => i.day), ['2026-09-22', '2026-03-02']);
  assert.deepEqual(sb._filterSessions(items, 'nct 03-02', 'newest').map((i) => i.day), ['2026-03-02']);
  assert.deepEqual(sb._filterSessions(items, '', 'symbol').map((i) => i.symbol), ['LHSW', 'MNTS', 'NCT', 'NCT']);
  assert.equal(sb._filterSessions(items, 'zzz', 'newest').length, 0);
});

// ---------------- bot run labels ----------------

test('a long bot run title becomes a short label plus a detail line', () => {
  const sb = loadTradingCore(['_botRunLabel']);
  const r = {
    run_id: 'bt_x',
    title: '2026-08-14 16:10 · bt_norecall_nofs_sel · 96 sessions · 2026-01-14..2026-07-30 · filters.recall_tier_enabled=false',
    trades: 53, pnl: 3254.28, stressed: false,
  };
  const l = sb._botRunLabel(r);
  assert.equal(l.short, '2026-08-14 16:10 · bt_norecall_nofs_sel — 53 trades, +3254.28');
  assert.equal(l.detail, '96 sessions · 2026-01-14..2026-07-30 · filters.recall_tier_enabled=false');
  assert.equal(sb._botRunLabel({ run_id: 'old', trades: 2, pnl: -4, stressed: true }).short, 'old — 2 trades, -4.00 [stressed]');
});

// ---------------- hotkey upgrade ----------------

test('upgrading saved hotkeys adds the playback keys only where the chord and command are free', () => {
  const sb = loadTradingCore(['_migrateHotkeyBindings'], { consts: ['HK_V3_DEFAULTS'] });
  const saved = {
    global: {
      'Shift+S': { cmd: 'das:mine', args: {} },
      N: { cmd: 'das:news', args: {} },            // user already owns N
      'Alt+Left': { cmd: 'replay.back_5m', args: {} },
    },
    entry: { Enter: { cmd: 'trade.buy', args: {} } },
  };
  const out = sb._migrateHotkeyBindings(saved, 2);
  assert.equal(out.global.Space.cmd, 'replay.toggle');
  assert.equal(out.global['Shift+S'].cmd, 'das:mine');
  assert.equal(out.global.N.cmd, 'das:news');
  assert.equal(out.global['Alt+Left'].cmd, 'replay.back_5m');
  assert.equal(out.global['Alt+Shift+Left'], undefined); // back_5m is already bound elsewhere
  assert.equal(out.entry.Enter.cmd, 'trade.buy');
  // Already on v3: whatever the user cleared stays cleared.
  assert.equal(sb._migrateHotkeyBindings({ global: {} }, 3).global.Space, undefined);
});

// ---------------- order entry preview ----------------

test('the order preview shows cost, position and flags an order over buying power', () => {
  const sb = loadTradingCore(['_entryPreviewParts']);
  const parts = sb._entryPreviewParts({ shares: 100, px: 10.39, posShares: 39, posAvg: 10.39, bpEnabled: true, bpLeft: 500 });
  assert.deepEqual([...parts.map((p) => p.k)], ['Est. cost', 'Position', 'Buying power left']);
  assert.equal(parts[0].v, '$1039.00');
  assert.equal(parts[0].over, true);
  assert.equal(parts[1].v, '39 sh @ 10.3900');
  const flat = sb._entryPreviewParts({ shares: 0, px: null, posShares: 0, bpEnabled: false });
  assert.equal(flat[0].v, '—');
  assert.equal(flat[1].v, 'flat');
  assert.equal(flat.length, 2);
});

test('fill sound is off by default and round-trips through settings', () => {
  const sb = loadTradingCore(['_normalizeSimSettings'], { consts: ['SIM_SETTINGS_DEFAULTS'] });
  assert.equal(sb._normalizeSimSettings(null).fillSound, false);
  assert.equal(sb._normalizeSimSettings({ version: 1, fillSound: true }).fillSound, true);
});
