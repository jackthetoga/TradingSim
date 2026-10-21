"""
The labeled long entries to time, each located in its transcript: the video time of the narration
that best matches his quoted setup words.
"""
from __future__ import annotations

import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

from common import CFG, REPO

WORD = re.compile(r"[a-z0-9]+")


def toks(s):
    return WORD.findall(str(s or "").lower().replace("'", ""))


def main(out_path: Path) -> list:
    sys.path.insert(0, str(REPO / "Simulator"))
    from DataCatalog import scan_catalog

    have = {(it.symbol, it.day) for it in scan_catalog(CFG.data_dir, tz_name="America/New_York")}
    L = [json.loads(l) for l in open(CFG.examples)]
    by_vid = defaultdict(list)
    for x in L:
        if x.get("is_own_trade") and x.get("side") == "long" and x.get("date") and x.get("ticker"):
            by_vid[x["video_id"]].append(x)
    out = []
    for vid, xs in by_vid.items():
        tp = CFG.archive / "data" / "transcripts" / f"{vid}.json"
        segs = json.load(open(tp))["segments"] if tp.exists() else []
        seg_toks = [toks(s["text"]) for s in segs]
        df = Counter(w for st in seg_toks for w in set(st))
        n = max(1, len(segs))
        for x in sorted(xs, key=lambda x: x.get("n") or 0):
            q = toks(x.get("his_setup_words"))
            best, bi = 0.0, None
            if q and segs:
                qs = set(q)
                for i in range(len(segs)):
                    # window of 3 segments: quotes often span a boundary
                    w = set(seg_toks[i]) | set(seg_toks[i + 1] if i + 1 < len(segs) else []) | set(seg_toks[i + 2] if i + 2 < len(segs) else [])
                    sc = sum((1.0 / (1 + df[k] / n * 20)) for k in qs & w) / sum(1.0 / (1 + df[k] / n * 20) for k in qs)
                    if sc > best:
                        best, bi = sc, i
            e = x.get("entry") or {}
            out.append({
                "id": x["example_id"], "vid": vid, "n": x.get("n"), "day": x["date"], "sym": x["ticker"],
                "local": (x["ticker"], x["date"]) in have, "clock": e.get("clock"), "px": e.get("px"), "qty": e.get("qty"),
                "setup": x.get("setup_label"), "words": x.get("his_setup_words"),
                "narr_vt": segs[bi]["start"] if bi is not None and best >= 0.5 else None,
                "narr_score": round(best, 2),
            })
    Path(out_path).write_text(json.dumps(out, indent=0))
    print(len(out), "targets,", sum(o["local"] for o in out), "on our tape,",
          sum(o["narr_vt"] is not None for o in out), "located in the narration ->", out_path)
    return out
