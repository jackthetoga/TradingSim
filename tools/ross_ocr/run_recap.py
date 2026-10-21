"""
Entries off recap videos (a media player replaying his recording): the inner Lightspeed Positions
window, the title-bar clock and the order log. He pauses and scrubs, so every frame carries its own
clock read, and a position change only counts as timed when the clock ran continuously across it.

regions: [positions, clock, order log].
Writes <cache>/ev/<vid>.json (position events) and <cache>/ev/<vid>.exec.json (order-log fills).
"""
from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from typing import Iterable, List

import crop_ocr
import feat
import track
from common import CFG
from run_exec import parse_frame

QTY = re.compile(r"^-?\d[\d,]*$")


def read_ls_positions(boxes, syms):
    """({sym: qty}, {sym: cost basis}) from a Lightspeed Positions window, or None if no header."""
    rows = feat.rows(boxes, gap=0.03)
    hy = None
    for seg in rows:
        words = " ".join(t for t, _ in feat.tokens(seg))
        if re.search(r"(?i)(sym|bym|ymb)", words) and re.search(r"(?i)(bas|siz|size|sae|ste|pos)", words):
            hy = seg[0][3]
            break
    if hy is None:
        return None
    pos, avg = {}, {}
    for seg in rows:
        if seg[0][3] <= hy + 0.002:
            continue
        toks = feat.tokens(seg)
        if not toks:
            continue
        sym = re.sub(r"[^A-Z]", "", toks[0][0].upper())
        if sym not in syms:
            continue
        q = next((feat.to_int(t) for t, _ in toks[1:] if QTY.match(t)), None)
        pos[sym] = q
        avg[sym] = next((p for p in (feat.to_px(t) for t, _ in toks[1:] if "." in t) if p), None)
    return pos, avg


def frame_state(f, syms):
    clock = track.read_clock(track.region_boxes(f, 1))
    res = read_ls_positions(track.region_boxes(f, 0), syms)
    return clock, res


def exec_fills(F, syms):
    """Distinct fills from the order-log crop, voted across frames and checked against the frame clock."""
    seen, first_vt = Counter(), {}
    for f in F:
        clock = track.read_clock(track.region_boxes(f, 1))
        if clock is None:
            continue
        fs, _ = parse_frame(track.region_boxes(f, 2), syms)
        for x in fs:
            if not (clock - 4 * 3600 <= x["t"] <= clock + 2):
                continue
            k = (x["t"], x["sym"], x["side"], x["px"], x["qty"])
            seen[k] += 1
            first_vt.setdefault(k, f["vt"])
    by = defaultdict(list)
    for k, n in seen.items():
        if n >= 2:
            by[(k[0], k[1], k[2])].append(k)
    uniq = []
    for (t, sym, side), ks in sorted(by.items()):
        px = Counter(k[3] for k in ks if k[3]).most_common(1)
        qty = Counter(k[4] for k in ks if k[4]).most_common(1)
        uniq.append({"t": t, "clock_s": feat.fmt(t), "sym": sym, "side": side, "px": px[0][0] if px else None,
                     "qty": qty[0][0] if qty else None, "reads": sum(seen[k] for k in ks), "vt": min(first_vt[k] for k in ks)})
    clusters = []
    for u in sorted([u for u in uniq if u["side"] == "B"], key=lambda u: u["t"]):
        if clusters and clusters[-1]["sym"] == u["sym"] and u["t"] - clusters[-1]["t_last"] <= 5:
            clusters[-1]["fills"].append(u)
            clusters[-1]["t_last"] = u["t"]
        else:
            clusters.append({"sym": u["sym"], "t": u["t"], "t_last": u["t"], "fills": [u]})
    for c in clusters:
        c["qty"] = sum(f["qty"] or 0 for f in c["fills"]) or None
        pq = [(f["px"], f["qty"] or 1) for f in c["fills"] if f["px"]]
        c["px"] = round(sum(p * w for p, w in pq) / sum(w for _, w in pq), 4) if pq else None
        c["clock_s"] = feat.fmt(c["t"])
    return uniq, clusters


def offsets(F):
    """[(vt, clock - vt)] from keyframes, for fixing misread hour digits."""
    out = []
    for f in F:
        c = track.read_clock(track.region_boxes(f, 1))
        if c is not None:
            out.append((f["vt"], c - f["vt"]))
    return out


def fix_hour(clock, vt, offs):
    if clock is None:
        return None
    near = sorted(o for v, o in offs if abs(v - vt) <= 40)
    if len(near) < 3:
        return clock
    ref = vt + near[len(near) // 2]
    d = clock - ref
    k = round(d / 3600)
    if k and abs(d - k * 3600) <= 90:
        return clock - k * 3600
    return clock


def timed_change(sub, sym, q0, syms, offs=()):
    """First frame showing > q0 shares with a continuous clock from the last frame showing q0."""
    prev = None  # (vt, clock) of the latest frame still at q0 with a clock read
    for f in sub:
        clock, res = frame_state(f, syms)
        clock = fix_hour(clock, f["vt"], offs)
        if not res:
            continue
        q = res[0].get(sym, 0) or 0
        if q <= q0:
            if clock is not None:
                prev = (f["vt"], clock)
            continue
        if prev is None:
            return None
        dt = f["vt"] - prev[0]
        if clock is None:
            # take the next clock read within a second
            nxt = [(g["vt"], track.read_clock(track.region_boxes(g, 1))) for g in sub if f["vt"] < g["vt"] <= f["vt"] + 1.0]
            nxt = [(v, fix_hour(c, v, offs)) for v, c in nxt if c is not None]
            if not nxt:
                return None
            clock = nxt[0][1] - (nxt[0][0] - f["vt"])
        if not (-0.6 <= clock - prev[1] - dt <= 1.6):
            return {"vt": f["vt"], "clock": None, "clock_lo": prev[1], "clock_hi": clock, "qty": q,
                    "avg": res[1].get(sym), "how": "jump"}
        return {"vt": f["vt"], "clock": round(clock), "clock_lo": prev[1], "clock_hi": clock, "qty": q,
                "avg": res[1].get(sym), "how": "fine"}
    return None


def main(vid: str, regions: List[List[float]], syms: Iterable[str], scale: float = 3) -> dict:
    syms = set(syms)
    F = track.load2(crop_ocr.cached(vid, regions, "keyframes", "recap", scale=scale))
    ser = defaultdict(list)
    for f in F:
        clock, res = frame_state(f, syms)
        if not res:
            continue
        for s in syms:
            q = res[0].get(s, "absent")
            ser[s].append((f["vt"], q))
    offs = offsets(F)
    evs = []
    for sym in sorted(syms):
        for a, b, q0, q1 in track.events(ser.get(sym, []), merge_s=4.0):
            evs.append({"sym": sym, "a": a, "b": b, "q0": q0, "q1": q1})
    windows = [[max(0.0, e["a"] - 0.25), e["b"] + 1.0] for e in evs]
    FF = track.load2(crop_ocr.cached(vid, regions, "windows:4", "recap_fine", windows, scale)) if windows else []
    for e, (t0, t1) in zip(evs, windows):
        sub = [f for f in FF if t0 - 0.01 <= f["vt"] <= t1 + 0.01]
        hit = timed_change(sub, e["sym"], e["q0"], syms, offs)
        if hit:
            e.update(hit)
        else:
            e.update(vt=e["b"], clock=None, how="untimed")
        e["clock_s"] = feat.fmt(e["clock"]) if e.get("clock") is not None else None
    fills, clusters = exec_fills(F, syms)
    out = {"vid": vid, "regions": regions, "recap": True, "events": evs}
    ev = CFG.dir("ev")
    (ev / f"{vid}.json").write_text(json.dumps(out, indent=1))
    (ev / f"{vid}.exec.json").write_text(json.dumps({"vid": vid, "region": regions[2], "recap": True, "fills": fills,
                                                    "bought_msgs": [], "buy_clusters": clusters}, indent=1))
    return out
