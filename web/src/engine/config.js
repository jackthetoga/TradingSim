/** Disk-backed configs under Configs/, shared with the legacy UI. */

export async function loadConfig(name) {
  try {
    const r = await fetch(`/api/config/load?name=${encodeURIComponent(name)}`);
    if (!r.ok) return null;
    const j = await r.json();
    return j?.data ?? null;
  } catch {
    return null;
  }
}

const timers = {};
export function scheduleConfigSave(name, data) {
  clearTimeout(timers[name]);
  timers[name] = setTimeout(() => {
    fetch('/api/config/save', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name, data }),
    }).catch(() => {});
  }, 350);
}

export async function postJson(url, body) {
  const resp = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body ?? {}),
  });
  const data = await resp.json().catch(() => null);
  return { ok: resp.ok, status: resp.status, data };
}

export async function getJson(url) {
  const resp = await fetch(url);
  const data = await resp.json().catch(() => null);
  return { ok: resp.ok, status: resp.status, data };
}

export function lsGet(key, fallback) {
  try {
    const raw = localStorage.getItem(key);
    return raw == null ? fallback : JSON.parse(raw);
  } catch {
    return fallback;
  }
}

export function lsSet(key, value) {
  try { localStorage.setItem(key, JSON.stringify(value)); } catch { /* storage full or disabled */ }
}
