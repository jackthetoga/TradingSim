/**
 * Loads named function declarations out of the extracted frontend and evaluates them in a sandbox.
 *
 * The point is to test the REAL shipped code rather than a transcription of it. The frontend still
 * lives inside a Python string, so it cannot be imported; pulling the declarations out by name and
 * running them against a small stub of the globals they touch gives genuine regression coverage
 * without duplicating the logic (a copy would silently drift from the original).
 */
import { readFileSync, existsSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const bundlePath = resolve(root, 'build/frontend.js');

function frontendSource() {
  if (!existsSync(bundlePath)) {
    execFileSync('node', [resolve(root, 'tools/extract_frontend.mjs')], { cwd: root });
  }
  return readFileSync(bundlePath, 'utf8');
}

/** Extracts `function <name>(...) { ... }` by brace matching from the given source. */
function extractFunction(src, name) {
  const re = new RegExp(`function\\s+${name}\\s*\\(`, 'g');
  const m = re.exec(src);
  if (!m) throw new Error(`function ${name}() not found in extracted frontend`);
  const open = src.indexOf('{', m.index + m[0].length - 1);
  if (open < 0) throw new Error(`malformed declaration for ${name}`);
  let depth = 0;
  let inStr = null;
  let inTemplate = 0;
  for (let i = open; i < src.length; i++) {
    const ch = src[i];
    const prev = src[i - 1];
    if (inStr) {
      if (ch === inStr && prev !== '\\') inStr = null;
      continue;
    }
    if (ch === "'" || ch === '"') { inStr = ch; continue; }
    if (ch === '`') { inTemplate = inTemplate ? 0 : 1; continue; }
    if (inTemplate) continue;
    if (ch === '/' && src[i + 1] === '/') { i = src.indexOf('\n', i); if (i < 0) break; continue; }
    if (ch === '{') depth++;
    else if (ch === '}') {
      depth--;
      if (depth === 0) return src.slice(m.index, i + 1);
    }
  }
  throw new Error(`unbalanced braces while extracting ${name}`);
}

/**
 * Builds a sandbox containing the requested functions plus the mutable module state they read.
 * Returns the sandbox so tests can inspect `positions`, `orders`, etc. directly.
 */
export function loadTradingCore(names, { settings = {} } = {}) {
  const src = frontendSource();
  const defaults = {
    version: 1,
    allowShorting: false,
    buyingPowerEnabled: false,
    buyingPower: 1800,
    latencyEnabled: false,
    latencyMs: 0,
    slippageEnabled: false,
    slippageTicks: 1,
    feesEnabled: true,
    commissionPerShare: 0.0006,
    minCommission: 0,
    secFeeRate: 0.0000278,
    tafPerShare: 0.000166,
    tafMaxPerOrder: 8.3,
  };

  const sandbox = {
    positions: new Map(),
    orders: new Map(),
    fills: [],
    currentBook: { bids: [], asks: [] },
    lastTrade: null,
    playheadNs: null,
    isPaused: true,
    simSettings: { ...defaults, ...settings },
    loadSimSettings() { return sandbox.simSettings; },
    console,
    Math,
    Number,
    String,
    Boolean,
    Array,
    Object,
    JSON,
    Map,
    Set,
    isNaN,
    Infinity,
    NaN,
  };

  const code = names.map((n) => extractFunction(src, n)).join('\n\n');
  vm.createContext(sandbox);
  vm.runInContext(code, sandbox, { filename: 'frontend-extract.js' });
  return sandbox;
}
