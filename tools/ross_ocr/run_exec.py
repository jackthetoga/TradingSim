"""
Fills off an on-screen Lightspeed order log ("Executed or Cancelled Orders" plus "Messages").
Writes <cache>/ev/<vid>.exec.json with every distinct fill read and the buy clusters (entries and adds).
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


def parse_frame(boxes, syms):
    fills, msgs = [], []
    for seg in feat.rows(boxes, gap=0.02):
        toks = [t for t, _ in feat.tokens(seg)]
        text = " ".join(toks)
        ts = feat.times_in(text)
        if not ts:
            continue
        up = [re.sub(r"[^A-Z]", "", w.upper()) for w in toks]
        sym = next((u for u in up if u in syms), None)
        m = re.search(r"\b(BOUGHT|SOLD|SHORTED|COVERED)\b\s+([\d,]+)", text)
        if m:
            msgs.append({"t": ts[0], "kind": m.group(1), "pos": feat.to_int(m.group(2)), "sym": sym})
            continue
        if sym is None:
            continue
        side = "B" if re.search(r"\b(BOT|B0T|8OT|HOT|BOI|BUY|B)\b", text) else "S" if re.search(r"\b(SLD|SLO|SL0|5LD|SELL|SS|S|SHRT)\b", text) else None
        if side is None:
            continue
        pxs = [p for p in (feat.to_px(w) for w in toks) if p]
        q = re.search(r"\b(\d[\d,]*)\s*/\s*(\d[\d,]*)\b", text)
        qty = feat.to_int(q.group(1)) if q else None
        fills.append({"t": ts[0], "sym": sym, "side": side, "px": pxs[0] if pxs else None, "qty": qty, "text": text})
    return fills, msgs


def main(vid: str, region: List[float], syms: Iterable[str], scale: float = 2) -> dict:
    syms = set(syms)
    F = track.load2(crop_ocr.cached(vid, [region], "keyframes", "exec", scale=scale))
    fills, msgs = Counter(), Counter()
    first_vt = {}
    for f in F:
        fs, ms = parse_frame(track.region_boxes(f, 0), syms)
        for x in fs:
            k = (x["t"], x["sym"], x["side"], x["px"], x["qty"])
            fills[k] += 1
            first_vt.setdefault(k, f["vt"])
        for x in ms:
            k = (x["t"], x["kind"], x["pos"], x["sym"])
            msgs[k] += 1
    # a fill must be read on at least two frames, or agree with a message at the same second
    msg_secs = {(k[0], k[3]) for k in msgs}
    good = [k for k, n in fills.items() if n >= 2 or (k[0], k[1]) in msg_secs]
    # collapse misreads of the same fill (same second, side, sym): keep the most frequent price/qty
    by = defaultdict(list)
    for k in good:
        by[(k[0], k[1], k[2])].append(k)
    uniq = []
    for (t, sym, side), ks in sorted(by.items()):
        px = Counter(k[3] for k in ks if k[3]).most_common(1)
        qty = Counter(k[4] for k in ks if k[4]).most_common(1)
        uniq.append({"t": t, "clock_s": feat.fmt(t), "sym": sym, "side": side, "px": px[0][0] if px else None,
                     "qty": qty[0][0] if qty else None, "reads": sum(fills[k] for k in ks), "vt": min(first_vt[k] for k in ks)})
    bought = sorted({(k[0], k[3], k[2]) for k, n in msgs.items() if k[1] == "BOUGHT" and n >= 1})
    # buy clusters: buys of one symbol within 5 s of each other
    clusters = []
    buys = sorted([u for u in uniq if u["side"] == "B"], key=lambda u: u["t"])
    for u in buys:
        if clusters and clusters[-1]["sym"] == u["sym"] and u["t"] - clusters[-1]["t_last"] <= 5:
            c = clusters[-1]
            c["fills"].append(u)
            c["t_last"] = u["t"]
        else:
            clusters.append({"sym": u["sym"], "t": u["t"], "t_last": u["t"], "fills": [u]})
    for c in clusters:
        q = sum(f["qty"] or 0 for f in c["fills"])
        c["qty"] = q or None
        pq = [(f["px"], f["qty"] or 1) for f in c["fills"] if f["px"]]
        c["px"] = round(sum(p * w for p, w in pq) / sum(w for _, w in pq), 4) if pq else None
        c["clock_s"] = feat.fmt(c["t"])
    out = {"vid": vid, "region": region, "fills": uniq, "bought_msgs": bought, "buy_clusters": clusters}
    (CFG.dir("ev") / f"{vid}.exec.json").write_text(json.dumps(out, indent=1))
    return out
