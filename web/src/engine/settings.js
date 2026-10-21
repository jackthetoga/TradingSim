import { emit } from './store.js';
import { loadConfig, scheduleConfigSave, lsGet, lsSet } from './config.js';

const STORAGE_KEY = 'sim-settings-v1';

export const SIM_SETTINGS_DEFAULTS = {
  version: 1,
  allowShorting: false,
  buyingPowerEnabled: true,
  buyingPower: 1800,
  latencyEnabled: true,
  latencyMs: 150,
  slippageEnabled: true,
  slippageTicks: 1,
  // Without costs a penny scalp on 1000 shares reads +$10 when it is really break-even.
  feesEnabled: true,
  commissionPerShare: 0.0006,
  minCommission: 0,
  secFeeRate: 0.0000278,
  tafPerShare: 0.000166,
  tafMaxPerOrder: 8.30,
  maxDailyLossEnabled: false,
  maxDailyLoss: 100,
  hidePnl: false,
  fillSound: false,
};

export function normalizeSimSettings(obj) {
  const out = { ...SIM_SETTINGS_DEFAULTS };
  if (!obj || typeof obj !== 'object' || Number(obj.version || 0) !== 1) return out;
  const bools = ['allowShorting', 'buyingPowerEnabled', 'latencyEnabled', 'slippageEnabled', 'feesEnabled',
    'maxDailyLossEnabled', 'hidePnl', 'fillSound'];
  for (const k of bools) if (obj[k] != null) out[k] = !!obj[k];
  const nums = ['buyingPower', 'latencyMs', 'slippageTicks', 'commissionPerShare', 'minCommission', 'secFeeRate',
    'tafPerShare', 'tafMaxPerOrder', 'maxDailyLoss'];
  for (const k of nums) {
    const v = Number(obj[k]);
    if (obj[k] != null && Number.isFinite(v) && v >= 0) out[k] = v;
  }
  return out;
}

export const settings = normalizeSimSettings(lsGet(STORAGE_KEY, null));

export async function initSettings() {
  const disk = await loadConfig('settings');
  if (disk) Object.assign(settings, normalizeSimSettings(disk));
  emit('settings');
}

export function updateSettings(patch) {
  Object.assign(settings, normalizeSimSettings({ ...settings, ...patch, version: 1 }));
  lsSet(STORAGE_KEY, settings);
  scheduleConfigSave('settings', { ...settings });
  emit('settings', 'trading');
}

export function resetSettings() {
  updateSettings({ ...SIM_SETTINGS_DEFAULTS });
}
