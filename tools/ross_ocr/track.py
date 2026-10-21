"""Turn crop-pass OCR into a clock mapping and per-ticker position timeline, and find entry events."""
import gzip
import json
import re
import statistics
from collections import defaultdict

import feat


def load2(path):
    with gzip.open(path, "rt") as fh:
        F = [json.loads(l) for l in fh]
    F.sort(key=lambda f: f["vt"])
    return F


def region_boxes(f, ri):
    return [[t[1], t[2], t[3], t[4], t[5], t[6]] for t in f["r"] if t[0] == ri]


def read_clock(boxes):
    best = None
    for b in boxes:
        ts = feat.times_in(b[0])
        if ts and (best is None or b[5] > best[1]):
            best = (ts[0], b[5])
    return best[0] if best else None


def read_positions(boxes, syms=None, want_avg=False):
    """{sym: qty} from a positions panel crop: rows under a header whose 2nd column is Pos/Position."""
    rows = feat.rows(boxes, gap=0.03)
    avg = {}
    hdr = None
    for seg in rows:
        words = [t for t, _ in feat.tokens(seg)]
        if any(re.match(r"^(Pos|POS|Position|Positon|Pesltion|Pooltion|Shares|Qty)", w) for w in words) and \
                any(re.match(r"^(Sym|Symbol|Symb|Symbel|Ticker)", w, re.I) for w in words):
            hdr = seg
            break
    out = {}
    if hdr is None:
        return None
    # x span of the quantity column header
    qcol = None
    for t, b in feat.tokens(hdr):
        if re.match(r"^(Pos|POS|Position|Positon|Pesltion|Pooltion|Shares|Qty)", t) and not re.match(r"^PosAvg", t, re.I):
            qcol = (b[2], b[2] + b[4])
            break
    hy = hdr[0][3]
    for seg in rows:
        if seg[0][3] <= hy + 0.002:
            continue
        toks = feat.tokens(seg)
        if not toks:
            continue
        sym = re.sub(r"[^A-Z]", "", toks[0][0].upper())
        if not (1 <= len(sym) <= 5) or (syms and sym not in syms):
            continue
        qty = None
        cands = []
        for t, b in toks[1:]:
            v = feat.to_int(t)
            if v is None:
                continue
            cx = b[2] + b[4] / 2
            d = 0 if qcol is None else max(0.0, qcol[0] - 0.02 - (b[2] + b[4]), b[2] - (qcol[1] + 0.02))
            cands.append((d, cx, v))
        if cands:
            cands.sort()
            if cands[0][0] < 0.015:
                qty = cands[0][2]
        out[sym] = qty
        if want_avg:
            pxs = [feat.to_px(t) for t, _ in toks[1:]]
            avg[sym] = next((p for p in pxs if p), None)
    return (out, avg) if want_avg else out


CD = re.compile(r"CD[:;.]?\s*(\d{1,2})[:.](\d{2})")
HM = re.compile(r"(?<!\d)([0-2]?\d)[:.]([0-5]\d)")


def read_clock_cd(f):
    """
    Screen clock when the big clock's seconds are covered: its HH:MM (region 1) plus the seconds
    implied by any eSignal candle countdown on the chart title line (region 2).
    """
    full = read_clock(region_boxes(f, 1))
    if full is not None:
        return full
    hm = None
    for b in sorted(region_boxes(f, 1), key=lambda b: -b[5]):
        m = HM.search(b[0].replace(" ", ""))
        if m and 4 <= int(m.group(1)) <= 16:
            hm = int(m.group(1)) * 3600 + int(m.group(2)) * 60
            break
    if hm is None:
        return None
    secs = []
    for b in region_boxes(f, 2):
        for m in CD.finditer(b[0]):
            cd = int(m.group(1)) * 60 + int(m.group(2))
            if 10 < cd <= 300:
                secs.append((-cd) % 60)
    if not secs:
        return None
    s = max(set(secs), key=secs.count)
    if secs.count(s) * 2 < len(secs):
        return None
    return hm + s


def clock_map(F, ri=1, reader=None):
    """[(vt, offset)] where offset = screen clock - vt, from frames whose clock read agrees with its neighbors."""
    pts = []
    for f in F:
        c = reader(f) if reader else read_clock(region_boxes(f, ri))
        if c is not None:
            pts.append((f["vt"], c - f["vt"]))
    good = []
    for i, (vt, off) in enumerate(pts):
        nb = [o for v, o in pts[max(0, i - 6):i + 7] if abs(v - vt) < 60]
        med = statistics.median(nb)
        if abs(off - med) <= 1.5:
            good.append((vt, off))
    return good


def offset_at(cmap, vt, max_gap=45):
    """Clock offset at vt by nearest agreeing reads on both sides (None across a cut)."""
    import bisect
    vts = [v for v, _ in cmap]
    i = bisect.bisect_left(vts, vt)
    lo = cmap[i - 1] if i > 0 else None
    hi = cmap[i] if i < len(cmap) else None
    cands = [p for p in (lo, hi) if p and abs(p[0] - vt) <= max_gap]
    if not cands:
        return None
    if len(cands) == 2 and abs(cands[0][1] - cands[1][1]) > 1.5:
        # a cut between them: take the side that is closer
        return min(cands, key=lambda p: abs(p[0] - vt))[1] if min(abs(p[0] - vt) for p in cands) <= 6 else None
    return statistics.mean(p[1] for p in cands)


def position_series(F, syms, ri=0):
    """{sym: [(vt, qty)]} with qty None when the panel was read but the row was not."""
    ser = defaultdict(list)
    for f in F:
        pos = read_positions(region_boxes(f, ri), syms)
        if pos is None:
            continue
        for s in syms:
            if s in pos:
                ser[s].append((f["vt"], pos[s]))
            else:
                ser[s].append((f["vt"], "absent"))
    return ser


def events(series, merge_s=6.0):
    """
    Increases in position: [(vt_before, vt_after, qty_before, qty_after)].

    A change must hold for two reads, except a fresh entry of 100+ shares (a quick in-and-out can
    show on a single keyframe). Increases within merge_s of the previous one are one entry filling.
    """
    clean = [(vt, q if q != "absent" else 0) for vt, q in series if q is not None]
    out = []
    cur, cur_vt = 0, None
    for i, (vt, q) in enumerate(clean):
        if q == cur:
            cur_vt = vt
            continue
        persist = i + 1 >= len(clean) or clean[i + 1][1] == q
        if q > cur and (persist or (cur == 0 and q >= 100)):
            a = cur_vt if cur_vt is not None else vt - 3
            if out and vt - out[-1][1] <= merge_s and out[-1][3] == cur:
                out[-1] = (out[-1][0], out[-1][1], out[-1][2], q)
            else:
                out.append((a, vt, cur, q))
            cur, cur_vt = q, vt
        elif q < cur and persist:
            cur, cur_vt = q, vt
    return out
