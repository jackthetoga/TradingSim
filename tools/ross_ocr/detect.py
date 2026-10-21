"""
Propose crop regions for a video from 12 evenly spaced, fully OCR'd frames. Proposals are a starting
point for videos.json: check them against a frame before extracting (several entries there were
placed by hand).
"""
from __future__ import annotations

import json
import re
import statistics
import subprocess
from collections import Counter
from pathlib import Path
from typing import Optional

import feat
from common import CFG

N = 12
POSH = re.compile(r"^(Pos|POS|Position|Positon|Position Size)$")
SYMH = re.compile(r"^(Sym|Symbol|Symb)$")
RECAP_SEARCH = (0.0, 0.45, 0.7, 0.55)


def sample(vid: str) -> dict:
    dst = CFG.dir("sample") / f"{vid}.json"
    if dst.exists():
        return json.loads(dst.read_text())
    mp4 = CFG.video(vid)
    dur = float(subprocess.check_output(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0",
                                         str(mp4)], text=True).strip().rstrip(","))
    d = CFG.dir("sample") / vid
    d.mkdir(exist_ok=True)
    paths = []
    for i in range(N):
        t = dur * (i + 0.5) / N
        p = d / f"{t:09.2f}.jpg"
        subprocess.run(["ffmpeg", "-loglevel", "error", "-y", "-ss", f"{t:.2f}", "-i", str(mp4), "-frames:v", "1",
                        "-q:v", "2", str(p)], check=True)
        paths.append(p)
    out = subprocess.run([CFG.bin("ocr"), "accurate", *map(str, paths)], capture_output=True, text=True, check=True).stdout
    rows = [json.loads(l) for l in out.splitlines() if l.strip()]
    for r in rows:
        r["vt"] = float(Path(r["f"]).stem)
    doc = {"vid": vid, "dur": dur, "frames": rows}
    dst.write_text(json.dumps(doc))
    return doc


def layout(doc: dict) -> dict:
    """Clock kind, Sterling positions panel and order-log header seen across the sampled frames."""
    big, chart, symposh, exech = [], [], [], []
    for f in doc["frames"]:
        r = f["r"]
        for c in feat.clock_candidates(r):
            if c[1] == "big":
                big.append(c)
            elif c[1] == "chart":
                chart.append(c)
        syms = [t for t in r if SYMH.match(t[0].strip())]
        for t in r:
            txt = t[0].strip()
            if POSH.match(txt) or re.match(r"^(Sym|Symbol)\s+(Pos|Position)", txt):
                # a Sym/Symbol header on the same row to the left
                s = [b for b in syms if abs(b[3] - t[3]) < 0.008 and 0 <= t[2] - b[2] < 0.12]
                if s or re.match(r"^(Sym|Symbol)\s", txt):
                    sx = s[0][2] if s else t[2]
                    symposh.append((sx, t[3], t[2], t[4]))
            if re.search(r"Executed|Executions|Trade Log|Trades\b|Fills", txt):
                exech.append((t[2], t[3], txt[:30]))
    out = {"big": len(big), "chart": len(chart), "pos": len(symposh), "exec": len(exech)}
    if big:
        xs = statistics.median(c[3] for c in big)
        ys = statistics.median(c[4] for c in big)
        hs = statistics.median(c[2] for c in big)
        out["clock_region"] = [round(xs - 0.012, 3), round(max(0, ys - 0.01), 3), round(hs * 3.2 + 0.03, 3), round(hs + 0.02, 3)]
    if symposh:
        k = Counter((round(a[0], 2), round(a[1], 2)) for a in symposh).most_common(1)[0][0]
        sel = [a for a in symposh if (round(a[0], 2), round(a[1], 2)) == k]
        sx = statistics.median(a[0] for a in sel)
        sy = statistics.median(a[1] for a in sel)
        out["pos_region"] = [round(max(0, sx - 0.006), 3), round(max(0, sy - 0.008), 3), 0.19, 0.12]
    if exech:
        out["exec_hdr"] = Counter((round(a[0], 2), round(a[1], 2), a[2]) for a in exech).most_common(2)
    return out


def recap_regions(vid: str) -> Optional[dict]:
    """Inner Lightspeed Positions window, its title-bar clock and the order log in a recap's media player."""
    imgs = sorted(str(p) for p in (CFG.dir("sample") / vid).glob("*.jpg"))
    if not imgs:
        return None
    x0, y0, w, h = RECAP_SEARCH
    r = subprocess.run([CFG.bin("ocrroi"), "2", f"{x0},{y0},{w},{h}", *imgs], capture_output=True, text=True, check=True)
    pos, clk, exe = [], [], []
    for line in r.stdout.splitlines():
        d = json.loads(line)
        boxes = [t[1:] for t in d["r"]]
        titles = [b for b in boxes if re.search(r"(?i)(^|\s)p?o?s[il1]t[il1]ons\s*\d", b[0])]
        for t in titles:
            pos.append((t[2], t[3]))
            # Lightspeed title-bar clock sits ~0.04-0.06 above the Positions window
            for b in boxes:
                if feat.times_in(b[0]) and t[3] - 0.08 < b[3] < t[3] - 0.02 and b[2] > t[2] + 0.15:
                    clk.append((b[2], b[3], b[4], b[5]))
        for b in boxes:
            if re.search(r"(?i)(cuted|ecuted) or can", b[0]):
                exe.append((b[2], b[3]))
    if not pos or not clk:
        return None
    px, py = statistics.median(p[0] for p in pos), statistics.median(p[1] for p in pos)
    cx, cy = statistics.median(c[0] for c in clk), statistics.median(c[1] for c in clk)
    regs = [[round(px - 0.006, 4), round(py - 0.004, 4), 0.16, 0.15], [round(cx - 0.02, 4), round(cy - 0.008, 4), 0.09, 0.03]]
    if exe:
        ex, ey = statistics.median(e[0] for e in exe), statistics.median(e[1] for e in exe)
        regs.append([round(ex - 0.006, 4), round(ey - 0.006, 4), 0.16, round(min(0.2, 1 - ey + 0.006), 4)])
    else:
        regs.append([regs[0][0], regs[0][1] + 0.217, 0.16, round(1 - (regs[0][1] + 0.217), 4)])
    return {"regions": regs, "scale": 3}


def propose(vid: str) -> dict:
    """A videos.json entry: {"pos": ...} for a positions panel with a big clock, {"exec": ...} for an
    order log with time stamps, {"recap": ...} for a media-player recap."""
    lay = layout(sample(vid))
    out = {}
    if lay.get("pos_region") and lay["big"] >= 3:
        out["pos"] = {"regions": [lay["pos_region"], lay["clock_region"]], "scale": 2}
    if lay.get("exec_hdr"):
        hy = lay["exec_hdr"][0][0][1]
        out["exec"] = {"region": [0, max(0, hy - 0.006), 0.16, min(0.37, 1 - hy)], "scale": 2}
    if not out and lay["chart"] >= 3:
        rec = recap_regions(vid)
        if rec:
            out["recap"] = rec
    out["_layout"] = {k: v for k, v in lay.items() if k in ("big", "chart", "pos", "exec")}
    return out
