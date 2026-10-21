#!/usr/bin/env python
"""
Time Ross's labeled entries to the second by reading his screen in the archive videos.

    python tools/ross_ocr/ross_ocr.py build-tools          # compile the Vision OCR CLIs
    python tools/ross_ocr/ross_ocr.py targets              # labeled entries + narration times
    python tools/ross_ocr/ross_ocr.py extract [VID ...]    # OCR the regions in videos.json
    python tools/ross_ocr/ross_ocr.py match                # -> Data/ross_replays/ross_entry_seconds.json
    python tools/ross_ocr/ross_ocr.py all                  # all of the above
    python tools/ross_ocr/ross_ocr.py detect VID [VID ...] # propose videos.json regions for new videos
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import CFG, HERE, REPO  # noqa: E402
import datapaths  # noqa: E402  (REPO is on sys.path via common)

DEFAULT_OUT = datapaths.ROSS_REPLAYS_DIR / "ross_entry_seconds.json"


def build_tools(_args):
    b = CFG.dir("bin")
    for name in ("ocr", "ocrroi"):
        subprocess.run(["swiftc", "-O", str(HERE / f"{name}.swift"), "-o", str(b / name)], check=True)
        print("built", b / name)


def targets_path(args) -> Path:
    return Path(args.targets) if args.targets else CFG.cache / "targets.json"


def targets(args):
    import targets as t
    CFG.cache.mkdir(parents=True, exist_ok=True)
    t.main(targets_path(args))


def extract_one(vid, spec, syms):
    import run_exec
    import run_pos
    import run_recap
    if "recap" in spec:
        r = run_recap.main(vid, spec["recap"]["regions"], syms, spec["recap"]["scale"])
        msg = f"{len(r['events'])} recap events"
    else:
        msg = []
        if "pos" in spec:
            r = run_pos.main(vid, spec["pos"]["regions"], syms, spec["pos"]["scale"])
            msg.append(f"{len(r['events'])} position events")
        if "exec" in spec:
            r = run_exec.main(vid, spec["exec"]["region"], syms, spec["exec"]["scale"])
            msg.append(f"{len(r['buy_clusters'])} order-log buys")
        msg = ", ".join(msg)
    return f"{vid}: {msg}"


def extract(args):
    manifest = json.loads(CFG.manifest.read_text())
    syms = defaultdict(set)
    for t in json.load(open(targets_path(args))):
        syms[t["vid"]].add(t["sym"])
    vids = args.vids or sorted(manifest)
    missing = [v for v in vids if v not in manifest]
    if missing:
        sys.exit(f"not in {CFG.manifest.name}: {' '.join(missing)} (run detect, then add regions)")
    with ThreadPoolExecutor(args.jobs) as ex:
        for line in ex.map(lambda v: extract_one(v, manifest[v], syms[v]), vids):
            print(line, flush=True)


def match(args):
    import match as m
    m.main(targets_path(args), Path(args.out), args.vids or None)


def detect(args):
    import detect as d
    for v in args.vids:
        print(json.dumps({v: d.propose(v)}))


def run_all(args):
    build_tools(args)
    targets(args)
    args.vids = []
    extract(args)
    match(args)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--archive", help=f"Ross archive root (default {CFG.archive})")
    ap.add_argument("--cache", help=f"OCR cache dir (default {CFG.cache})")
    ap.add_argument("--targets", help="targets json (default <cache>/targets.json)")
    ap.add_argument("--workers", type=int, default=CFG.workers, help="parallel OCR processes per video")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("build-tools").set_defaults(fn=build_tools)
    sub.add_parser("targets").set_defaults(fn=targets)
    p = sub.add_parser("extract")
    p.add_argument("vids", nargs="*")
    p.add_argument("--jobs", type=int, default=2, help="videos in parallel")
    p.set_defaults(fn=extract)
    p = sub.add_parser("match")
    p.add_argument("vids", nargs="*", help="only these videos (default all)")
    p.add_argument("--out", default=str(DEFAULT_OUT))
    p.set_defaults(fn=match)
    p = sub.add_parser("all")
    p.add_argument("--jobs", type=int, default=2)
    p.add_argument("--out", default=str(DEFAULT_OUT))
    p.set_defaults(fn=run_all)
    p = sub.add_parser("detect")
    p.add_argument("vids", nargs="+")
    p.set_defaults(fn=detect)
    args = ap.parse_args()
    if args.archive:
        CFG.archive = Path(args.archive)
    if args.cache:
        CFG.cache = Path(args.cache)
    CFG.workers = args.workers
    args.fn(args)


if __name__ == "__main__":
    main()
