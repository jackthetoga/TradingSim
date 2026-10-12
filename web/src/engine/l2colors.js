/** Level 2 tier colors: each book level takes the next color in the list, cycling. Shared with the legacy UI. */
import { emit } from './store.js';
import { lsGet, lsSet } from './config.js';

const COLORS_KEY = 'sim-l2-tier-colors-v1';
const STYLE_KEY = 'tsim-l2-style-v1';
export const L2_DEFAULT_TIER_COLORS = ['#ffd400', '#ffffff', '#31ff69', '#ff3b3b'];

const isHex = (c) => /^#[0-9a-f]{6}$/i.test(String(c || ''));

function load() {
  const v = lsGet(COLORS_KEY, null);
  const out = Array.isArray(v) ? v.filter(isHex) : [];
  return out.length ? out : [...L2_DEFAULT_TIER_COLORS];
}

export const L2 = {
  colors: load(),
  style: lsGet(STYLE_KEY, 'tiers') === 'depth' ? 'depth' : 'tiers',
};

function save() {
  lsSet(COLORS_KEY, L2.colors);
  emit('l2colors');
}

export function tierBg(level) {
  const hex = L2.colors[level % L2.colors.length] || L2_DEFAULT_TIER_COLORS[0];
  const r = parseInt(hex.slice(1, 3), 16), g = parseInt(hex.slice(3, 5), 16), b = parseInt(hex.slice(5, 7), 16);
  return `rgba(${r},${g},${b},0.92)`;
}

export function setL2Style(style) {
  L2.style = style === 'depth' ? 'depth' : 'tiers';
  lsSet(STYLE_KEY, L2.style);
  emit('l2colors');
}

export function setTierColor(i, hex) {
  if (!isHex(hex)) return;
  L2.colors = L2.colors.map((c, j) => (j === i ? hex : c));
  save();
}

export function moveTierColor(i, dir) {
  const j = i + dir;
  if (j < 0 || j >= L2.colors.length) return;
  const next = [...L2.colors];
  [next[i], next[j]] = [next[j], next[i]];
  L2.colors = next;
  save();
}

export function removeTierColor(i) {
  if (L2.colors.length <= 1) return;
  L2.colors = L2.colors.filter((_, j) => j !== i);
  save();
}

export function addTierColor() {
  L2.colors = [...L2.colors, '#ffffff'];
  save();
}

export function resetTierColors() {
  L2.colors = [...L2_DEFAULT_TIER_COLORS];
  save();
}
