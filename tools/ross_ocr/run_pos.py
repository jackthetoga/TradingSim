"""
Entries off a Sterling positions panel plus the screen clock. A keyframe pass finds when each
position grows, then a 4 fps pass over each gap finds the first frame that shows it.

regions: [positions, big clock] or [positions, big clock, eSignal countdown strip].
Writes <cache>/ev/<vid>.json.
"""
from __future__ import annotations

import json
from typing import Iterable, List

import crop_ocr
import feat
import track
from common import CFG


def clock_of(f, n_regions):
    return track.read_clock_cd(f) if n_regions == 3 else track.read_clock(track.region_boxes(f, 1))


def first_with(F, sym, q_before, cmap, n_regions=2):
    """(vt, clock, qty, avg) of the first fine frame showing more than q_before shares of sym."""
    for f in F:
        res = track.read_positions(track.region_boxes(f, 0), {sym}, want_avg=True)
        if not res:
            continue
        pos, avg = res
        q = pos.get(sym)
        if q is not None and q > q_before:
            c = clock_of(f, n_regions)
            off = track.offset_at(cmap, f["vt"])
            # the clock crop can be mid-redraw; trust it only when it agrees with the mapping
            if c is not None and off is not None and abs(c - (f["vt"] + off)) > 1.5:
                c = None
            clock = c if c is not None else (f["vt"] + off if off is not None else None)
            return f["vt"], clock, q, avg.get(sym)
    return None


def main(vid: str, regions: List[List[float]], syms: Iterable[str], scale: float = 2) -> dict:
    syms = set(syms)
    kf = crop_ocr.cached(vid, regions, "keyframes", "pos", scale=scale)
    F = track.load2(kf)
    cmap = track.clock_map(F, reader=(lambda f: clock_of(f, len(regions))))
    ser = track.position_series(F, syms)
    evs = []
    for sym in sorted(syms):
        for a, b, q0, q1 in track.events(ser.get(sym, [])):
            evs.append({"sym": sym, "a": a, "b": b, "q0": q0, "q1": q1})
    windows = [[max(0.0, e["a"] - 0.25), e["b"] + 0.5] for e in evs]
    FF = track.load2(crop_ocr.cached(vid, regions, "windows:4", "pos_fine", windows, scale)) if windows else []
    for e, (t0, t1) in zip(evs, windows):
        sub = [f for f in FF if t0 - 0.01 <= f["vt"] <= t1 + 0.01]
        hit = first_with(sub, e["sym"], e["q0"], cmap, len(regions))
        if hit:
            e.update(vt=hit[0], clock=hit[1], qty_seen=hit[2], avg=hit[3], how="fine")
        else:
            off = track.offset_at(cmap, e["b"])
            e.update(vt=e["b"], clock=e["b"] + off if off is not None else None, how="keyframe")
        e["clock_s"] = feat.fmt(e["clock"]) if e.get("clock") is not None else None
    out = {"vid": vid, "regions": regions, "n_clock": len(cmap), "events": evs}
    (CFG.dir("ev") / f"{vid}.json").write_text(json.dumps(out, indent=1))
    return out
