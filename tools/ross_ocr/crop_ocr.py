"""
OCR fixed screen regions of a video (cropped, then upscaled inside ocrroi): at every keyframe, or at
a fixed rate inside time windows.

Output (gzip JSON lines): {"vt": video seconds, "r": [[region, text, conf, x, y, w, h], ...]} with
x, y, w, h normalized to the full frame (top-left origin).
"""
from __future__ import annotations

import gzip
import hashlib
import json
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import List, Optional, Sequence

from common import CFG

CHUNK = 25


def keyframe_times(mp4: Path) -> List[float]:
    """Presentation time (s) of every keyframe, from the container's packet timestamps."""
    out = subprocess.check_output(["ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
                                   "packet=pts_time,flags", "-of", "csv=p=0", str(mp4)], text=True)
    ts = []
    for line in out.splitlines():
        parts = line.strip().strip(",").split(",")
        if len(parts) >= 2 and "K" in parts[1] and parts[0] not in ("", "N/A"):
            ts.append(float(parts[0]))
    return sorted(ts)


def _ocr_chunk(args):
    scale, regs, paths = args
    out = subprocess.run([CFG.bin("ocrroi"), str(scale), regs, *map(str, paths)], capture_output=True, text=True,
                         check=True).stdout
    return [json.loads(l) for l in out.splitlines() if l.strip()]


def run(vid: str, regions: Sequence[Sequence[float]], mode: str, out: Path,
        windows: Optional[Sequence[Sequence[float]]] = None, scale: float = 2) -> int:
    """mode: "keyframes" or "windows:<fps>". Returns the number of frames read."""
    mp4 = CFG.video(vid)
    regions = [[max(0.0, r[0]), max(0.0, r[1]), min(r[2], 1 - max(0.0, r[0])), min(r[3], 1 - max(0.0, r[1]))]
               for r in regions]
    # encode only the union of the regions; OCR coordinates are mapped back to the full frame
    ux0, uy0 = min(r[0] for r in regions), min(r[1] for r in regions)
    ux1, uy1 = max(r[0] + r[2] for r in regions), max(r[1] + r[3] for r in regions)
    uw, uh = ux1 - ux0, uy1 - uy0
    crop = f"crop=iw*{uw:.4f}:ih*{uh:.4f}:iw*{ux0:.4f}:ih*{uy0:.4f}"
    rel = [[(r[0] - ux0) / uw, (r[1] - uy0) / uh, r[2] / uw, r[3] / uh] for r in regions]
    regs = ";".join(",".join(f"{min(1.0, max(0.0, v)):.4f}" for v in r) for r in rel)
    d = CFG.dir("frames") / f"{vid}_{Path(out).name}"
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    vts = {}
    if mode == "keyframes":
        times = keyframe_times(mp4)
        subprocess.run(["ffmpeg", "-loglevel", "error", "-hwaccel", "videotoolbox", "-skip_frame", "nokey", "-i", str(mp4),
                        "-vf", crop, "-fps_mode", "passthrough", "-q:v", "2", str(d / "%06d.jpg")], check=True)
        frames = sorted(d.glob("*.jpg"))
        if len(frames) != len(times):
            raise RuntimeError(f"{vid}: decoded {len(frames)} keyframes but the container lists {len(times)}")
        for p, t in zip(frames, times):
            vts[p.name] = t
    else:
        rate = float(mode.split(":")[1])
        for wi, (t0, t1) in enumerate(windows or []):
            sub = d / f"w{wi:04d}"
            sub.mkdir()
            subprocess.run(["ffmpeg", "-loglevel", "error", "-hwaccel", "videotoolbox", "-ss", f"{t0:.3f}", "-i", str(mp4),
                            "-t", f"{t1 - t0:.3f}", "-vf", f"fps={rate},{crop}", "-q:v", "2", str(sub / "%05d.jpg")],
                           check=True)
            for p in sub.glob("*.jpg"):
                vts[f"{sub.name}/{p.name}"] = round(t0 + (int(p.stem) - 1) / rate, 3)
    frames = sorted(d.rglob("*.jpg"))
    chunks = [(scale, regs, frames[i:i + CHUNK]) for i in range(0, len(frames), CHUNK)]
    rows = []
    with ThreadPoolExecutor(CFG.workers) as ex:
        for res in ex.map(_ocr_chunk, chunks):
            rows.extend(res)
    tmp = Path(str(out) + ".tmp")
    with gzip.open(tmp, "wt") as fh:
        for r in rows:
            p = Path(r["f"])
            key = p.name if mode == "keyframes" else f"{p.parent.name}/{p.name}"
            rr = [[t[0], t[1], t[2], ux0 + t[3] * uw, uy0 + t[4] * uh, t[5] * uw, t[6] * uh] for t in r["r"]]
            fh.write(json.dumps({"vt": round(vts[key], 3), "r": rr}, separators=(",", ":")) + "\n")
    tmp.rename(out)
    shutil.rmtree(d, ignore_errors=True)
    return len(frames)


def cached(vid: str, regions, mode: str, tag: str, windows=None, scale: float = 2) -> Path:
    """Run once per (video, regions, scale, mode, windows); later calls reuse the cached reads."""
    key = json.dumps([regions, scale, mode, windows], separators=(",", ":"))
    h = hashlib.sha1(key.encode()).hexdigest()[:10]
    out = CFG.dir("reads") / f"{vid}.{tag}.{h}.jsonl.gz"
    if not out.exists():
        n = run(vid, regions, mode, out, windows, scale)
        print(f"  {vid} {mode}: {n} frames", flush=True)
    return out
