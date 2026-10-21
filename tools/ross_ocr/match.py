"""
Match on-screen entry events to the labeled examples, snap each to its print on the tape, and write
the per-example second timings (Data/ross_replays/ross_entry_seconds.json).
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Iterable, Optional

from common import CFG, day0, hms, window

WINDOW = {"position": (-4.0, 1.0), "execlog": (-2.0, 1.5)}


def px_tol(px):
    return max(0.12, 0.025 * px)


def load_events(ev: Path, vid: str):
    out = []
    p = ev / f"{vid}.json"
    if p.exists():
        for e in json.load(open(p))["events"]:
            lo = None
            if e.get("clock") is None:
                lo, hi = e.get("clock_lo"), e.get("clock_hi")
                if e.get("how") != "jump" or lo is None or hi is None or not (0 < hi - lo <= 35):
                    continue
                t = hi
            else:
                t = e["clock"]
            out.append({"src": "position", "sym": e["sym"], "t": t, "t_lo": lo, "vt": e["vt"], "q1": e["q1"],
                        "px": e.get("avg") if e["q0"] == 0 else None, "qty": e["q1"] - e["q0"],
                        "add": e["q0"] > 0, "how": e.get("how")})
    p = ev / f"{vid}.exec.json"
    if p.exists():
        for c in json.load(open(p))["buy_clusters"]:
            out.append({"src": "execlog", "sym": c["sym"], "t": c["t"], "vt": min(f["vt"] for f in c["fills"]),
                        "px": c["px"], "qty": c["qty"], "add": None, "how": "log",
                        "px_first": c["fills"][0]["px"], "qty_first": c["fills"][0]["qty"]})
    # one entry seen on both the positions panel and the execution log: keep the log (exact fill time)
    out.sort(key=lambda e: (e["sym"], e["t"]))
    ded = []
    for e in out:
        if ded and ded[-1]["sym"] == e["sym"] and ded[-1]["src"] != e["src"] and \
                (ded[-1].get("t_lo") or ded[-1]["t"]) - 5 <= e["t"] and e["t"] - (e.get("t_lo") or ded[-1]["t"]) <= 5:
            if e["src"] == "execlog":
                p = ded[-1]
                e.update(pos_px=p["px"], alt_qty=p["qty"], q1=p.get("q1"), add=p["add"], pos_t=p["t"])
                ded[-1] = e
            else:
                ded[-1].update(pos_px=e["px"], alt_qty=e["qty"], q1=e.get("q1"), add=e["add"], pos_t=e["t"])
            continue
        ded.append(e)
    return ded


def cost(x, e, live):
    """Match cost of example x to event e (None = incompatible)."""
    c = 0.0
    pxs = [p for p in (e["px"], e.get("pos_px")) if p is not None]
    if x["px"] is not None and pxs:
        d = min(abs(float(x["px"]) - p) for p in pxs)
        if d > 2.5 * px_tol(float(x["px"])):
            return None
        c += d / px_tol(float(x["px"]))
    elif x["px"] is not None:
        # an add: check the labeled price traded at the event
        w = window(x["day"], x["sym"], e["t"] - 4, e["t"] + 2)
        if w and min(abs(p - float(x["px"])) for _, p, _ in w) > px_tol(float(x["px"])):
            return None
        c += 0.5
    else:
        c += 0.7
    if x["qty"] and e["qty"]:
        near = [q for q in (e["qty"], e.get("q1"), e.get("alt_qty")) if q]
        c += 0 if any(abs(q - x["qty"]) <= 0.1 * x["qty"] for q in near) else 0.4
    parts = str(x["clock"] or "").split(":")
    if len(parts) == 3:
        h, m, s = map(int, parts)
        dt = abs(e["t"] - (h * 3600 + m * 60 + s))
        if dt > 90:
            return None
        return c + dt / 15
    if x["narr_vt"] is not None:
        dt = x["narr_vt"] - e["vt"]
        if live == "recap":
            if abs(dt) > 150:
                return None
            c += abs(dt) / 60
        else:
            if not (-90 <= dt <= 180):
                return None
            c += abs(dt - 8) / 90
    if x["clock"] and len(str(x["clock"]).split(":")) >= 2:
        h, m = map(int, str(x["clock"]).split(":")[:2])
        dm = abs(e["t"] - (h * 3600 + m * 60 + 30)) / 60
        c += min(dm, 10) * 0.08
    return c


def assign(xs, es, live, max_cost=1.6):
    """Lowest-cost one-to-one pairs without an ordering constraint (recaps narrate out of order)."""
    cands = []
    for i, x in enumerate(xs):
        for j, e in enumerate(es):
            c = cost(x, e, live)
            if c is not None and c < max_cost:
                cands.append((c, i, j))
    used_x, used_e, pairs = set(), set(), []
    for c, i, j in sorted(cands):
        if i in used_x or j in used_e:
            continue
        used_x.add(i)
        used_e.add(j)
        pairs.append((xs[i], es[j], c))
    return pairs


def align(xs, es, live):
    """Monotonic alignment (both in time order) minimizing total cost; skips cost SKIP_X / SKIP_E."""
    SKIP_X, SKIP_E = 1.6, 0.25
    n, m = len(xs), len(es)
    INF = float("inf")
    D = [[INF] * (m + 1) for _ in range(n + 1)]
    B = [[None] * (m + 1) for _ in range(n + 1)]
    D[0][0] = 0
    for i in range(n + 1):
        for j in range(m + 1):
            if D[i][j] == INF:
                continue
            if i < n and D[i][j] + SKIP_X < D[i + 1][j]:
                D[i + 1][j], B[i + 1][j] = D[i][j] + SKIP_X, (i, j, None)
            if j < m and D[i][j] + SKIP_E < D[i][j + 1]:
                D[i][j + 1], B[i][j + 1] = D[i][j] + SKIP_E, (i, j, None)
            if i < n and j < m:
                c = cost(xs[i], es[j], live)
                if c is not None and D[i][j] + c < D[i + 1][j + 1]:
                    D[i + 1][j + 1], B[i + 1][j + 1] = D[i][j] + c, (i, j, c)
    pairs = []
    i, j = n, m
    while (i, j) != (0, 0):
        pi, pj, c = B[i][j]
        if c is not None:
            pairs.append((xs[pi], es[pj], c))
        i, j = pi, pj
    return pairs[::-1]


def snap_unique(day, sym, lo, hi, px, qty):
    """Across a scrub gap: the single print at his price and exact size, if there is exactly one."""
    if px is None or not qty:
        return None
    tol = max(0.02, 0.004 * px)
    w = [(t, p, s) for t, p, s in window(day, sym, lo - 3, hi + 1) if abs(p - px) <= tol and s == qty]
    if len({round(t) for t, _, _ in w}) != 1:
        return None
    return {"t": w[0][0], "size": qty, "exact": True, "score": 3.0}


def snap(day, sym, t_screen, px, qty, src):
    """
    Exact print time of his fill: the one burst at his price that matches his size inside the
    source's window around the screen time. None when no burst or more than one burst qualifies.
    """
    if px is None or not qty:
        return None
    lo, hi = WINDOW[src]
    tol = max(0.02, 0.004 * px)
    hits = [(t, p, s) for t, p, s in window(day, sym, t_screen + lo, t_screen + hi + 1)
            if abs(p - px) <= tol and t_screen + lo <= t < t_screen + hi + 1]
    bursts = []
    for t, p, s in hits:
        if bursts and t - bursts[-1]["t1"] <= 0.05:
            b = bursts[-1]
            b["t1"], b["size"] = t, b["size"] + s
            b["exact"] = b["exact"] or s == qty
        else:
            bursts.append({"t0": t, "t1": t, "size": s, "exact": s == qty})
    ok = [b for b in bursts if b["exact"] or b["size"] == qty]
    if len(ok) != 1:
        return None
    return {"t": ok[0]["t0"], "size": ok[0]["size"], "exact": True, "score": 1.0}


def on_tape(day, sym, t, px):
    tol = max(0.03, 0.01 * px)
    return any(abs(p - px) <= tol for _, p, _ in window(day, sym, t - 15, t + 15))


def validate(rec):
    """Entry price must trade near the entry time; recover misread hour digits. False drops the record."""
    px = rec["px"] if rec["px"] is not None else (float(rec["label_px"]) if rec["label_px"] is not None else None)
    if px is None:
        return False
    rec["entry_px"] = px
    rec["on_our_tape"] = True
    if on_tape(rec["day"], rec["symbol"], rec["entry_t"], px):
        return True
    if rec["timing"] == "tape":
        return False
    for k in (1, -1, 2, -2):
        t = rec["entry_t"] + k * 3600
        if on_tape(rec["day"], rec["symbol"], t, px):
            rec["entry_t"], rec["screen_clock"], rec["hour_fixed"] = t, rec["screen_clock"] + k * 3600, k
            return True
    if not window(rec["day"], rec["symbol"], rec["entry_t"] - 15, rec["entry_t"] + 15):
        # our download does not cover this time: keep his screen time, unchecked
        rec["on_our_tape"] = False
        return True
    return False


def export(out, path: Path):
    entries = {}
    for xid, r in sorted(out.items()):
        ns = (day0(r["day"]) * 1_000_000_000) + int(round(r["entry_t"] * 1e6)) * 1000
        entries[xid] = {
            "day": r["day"], "symbol": r["symbol"], "video_id": r["video_id"], "video_s": r["vt"],
            "source": {"position": "positions window", "execlog": "execution log"}[r["source"]],
            "timing": r["timing"], "entry_clock": r["entry_clock"], "entry_ts_ns": ns,
            "screen_clock": hms(r["screen_clock"])[:8], "px": r["entry_px"], "qty": r["qty"],
            "on_our_tape": r["on_our_tape"], "label_px": r["label_px"], "label_clock": r["label_clock"],
            "match_cost": r["match_cost"],
        }
    doc = {"version": 1,
           "about": "Second each labeled Ross entry filled, read by OCR off his screen in the archive videos "
                    "(tools/ross_ocr). Proprietary course content: keep out of git.",
           "entries": entries}
    Path(path).write_text(json.dumps(doc, indent=1))


def main(targets: Path, out_path: Path, vids: Optional[Iterable[str]] = None) -> dict:
    ev = CFG.dir("ev")
    keep = set(vids) if vids else None
    by_vid = defaultdict(list)
    for t in json.load(open(targets)):
        if t["local"] and (keep is None or t["vid"] in keep):
            by_vid[t["vid"]].append(t)
    out, stats = {}, defaultdict(int)
    for vid, xs in by_vid.items():
        es = load_events(ev, vid)
        if not es:
            continue
        pj = ev / f"{vid}.json"
        live = "recap" if pj.exists() and json.load(open(pj)).get("recap") else True
        for sym in sorted({x["sym"] for x in xs}):
            xx = sorted([x for x in xs if x["sym"] == sym], key=lambda x: (x["n"] or 0))
            ee = [e for e in es if e["sym"] == sym]
            for x, e, c in (assign if live == "recap" else align)(xx, ee, live):
                px = e["px"] if e["px"] is not None else (float(x["px"]) if x["px"] is not None else None)
                if e.get("t_lo") is not None:
                    s = snap_unique(x["day"], sym, e["t_lo"], e["t"], px, e["qty"])
                    if not s:
                        continue
                elif e.get("px_first"):
                    s = snap(x["day"], sym, e["t"], e["px_first"], e.get("qty_first"), e["src"])
                elif e["add"] and x["px"] is not None:
                    s = snap(x["day"], sym, e["t"], float(x["px"]), e["qty"], e["src"])
                else:
                    s = snap(x["day"], sym, e["t"], px, e["qty"], e["src"])
                rec = {"day": x["day"], "symbol": sym, "video_id": vid, "vt": round(e["vt"], 2),
                       "screen_clock": e["t"], "source": e["src"], "px": px, "qty": e["qty"], "add": e["add"],
                       "label_px": x["px"], "label_clock": x["clock"], "match_cost": round(c, 2)}
                if s:
                    rec.update(tape_t=round(s["t"], 3), tape_size=s["size"], tape_exact=s["exact"], entry_t=round(s["t"], 3), timing="tape")
                else:
                    rec.update(entry_t=float(e["t"]), timing="screen")
                if not validate(rec):
                    stats["dropped_not_on_tape"] += 1
                    continue
                rec["entry_clock"] = hms(rec["entry_t"])
                out[x["id"]] = rec
                stats[rec["timing"]] += 1
    export(out, out_path)
    print(dict(sorted(stats.items())), "total", len(out), "->", out_path)
    return out
