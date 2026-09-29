/**
 * Extracts the inline <script> body from the INDEX_HTML string in Simulator/Simulator.py
 * into build/frontend.js so ESLint can see it.
 *
 * The frontend lives inside a Python raw string, which means no editor tooling, no linting and no
 * tests reach it. Until it is split into real modules, this keeps a linter in the loop: the line
 * numbers in the generated file map 1:1 onto Simulator.py, so reported positions stay useful.
 */
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const srcPath = resolve(root, 'Simulator/Simulator.py');
const outPath = resolve(root, 'build/frontend.js');

const src = readFileSync(srcPath, 'utf8');
const htmlMatch = src.match(/INDEX_HTML = r"""([\s\S]*?)"""\n/);
if (!htmlMatch) {
  console.error('Could not find INDEX_HTML in Simulator/Simulator.py');
  process.exit(1);
}

// Offset of the HTML body within the Python file, so emitted line numbers line up with Simulator.py.
const htmlStart = src.indexOf(htmlMatch[1]);
const htmlLineOffset = src.slice(0, htmlStart).split('\n').length - 1;
const html = htmlMatch[1];

// The server substitutes these placeholders with JSON before serving. Replace them with `null`
// so the extracted file is valid JavaScript.
const substitutePlaceholders = (s) => s.replace(/__(?:DISK_(?:LAYOUT|HOTKEYS|COMMANDS|SETTINGS)|APP_INFO)__/g, 'null');

const scriptRe = /<script(?![^>]*\bsrc=)[^>]*>([\s\S]*?)<\/script>/g;
const lines = new Array(htmlLineOffset).fill('');
let count = 0;
let m;
while ((m = scriptRe.exec(html)) !== null) {
  const bodyStart = m.index + m[0].indexOf(m[1]);
  const startLine = html.slice(0, bodyStart).split('\n').length - 1;
  const bodyLines = substitutePlaceholders(m[1]).split('\n');
  for (let i = 0; i < bodyLines.length; i++) {
    lines[htmlLineOffset + startLine + i] = bodyLines[i];
  }
  count++;
}

mkdirSync(dirname(outPath), { recursive: true });
writeFileSync(outPath, lines.join('\n'), 'utf8');
console.log(`extracted ${count} inline script block(s) -> build/frontend.js (${lines.length} lines, aligned to Simulator.py)`);
