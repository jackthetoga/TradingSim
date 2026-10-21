"""
tools/download_ross_sessions.py

Downloads every Ross Cameron session in the Live Trading Archive labels that is not in
databento_out yet: the (date, ticker) of each of his own dated entries in
Data/ross_lta/ross_lta_setup_examples.jsonl.

Each day is fetched once for all its tickers with Data/download_day_databento.download_day (trades,
1s bars and the derived 10s/1m/5m bars, consolidated MBP-10). The window is the pipeline's
07:00-10:30 ET, widened to 30 minutes either side of every entry clock that day. Days before
Databento's history start are skipped; trades before XNAS.BASIC's start come from XNAS.ITCH
(Nasdaq-only prints).

    python tools/download_ross_sessions.py --estimate     # free cost quote, downloads nothing
    python tools/download_ross_sessions.py                # download (needs DATABENTO_API_KEY)
    python tools/download_ross_sessions.py --youtube Data/ross_youtube/ross_youtube_trades.json \
        --days picked_days.json --log Data/ross_replays/download_log_youtube.json
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "Data"))
sys.path.insert(0, str(ROOT / "Simulator"))

import download_day_databento as dd  # noqa: E402
from DataCatalog import scan_catalog  # noqa: E402
import datapaths  # noqa: E402

DEFAULT_LO = 7 * 60
DEFAULT_HI = 10 * 60 + 30
PAD_MIN = 30


def _minutes(clock: Optional[str]) -> Optional[int]:
    try:
        h, m = str(clock).split(":")[:2]
        return int(h) * 60 + int(m)
    except (ValueError, AttributeError):
        return None


def missing_days(examples: Path, data: Path) -> Dict[str, Dict[str, object]]:
    """day -> {"symbols": [...], "lo": minutes ET, "hi": minutes ET, "entries": n}."""
    have = {(it.symbol, it.day) for it in scan_catalog(data, tz_name="America/New_York")}
    days: Dict[str, Dict[str, object]] = defaultdict(lambda: {"symbols": set(), "lo": DEFAULT_LO, "hi": DEFAULT_HI, "entries": 0})
    for line in examples.open():
        x = json.loads(line)
        day, sym = x.get("date"), x.get("ticker")
        if not (x.get("is_own_trade") and day and sym) or (sym, day) in have:
            continue
        d = days[day]
        d["symbols"].add(sym)
        d["entries"] += 1
        m = _minutes((x.get("entry") or {}).get("clock"))
        if m is not None:
            d["lo"] = max(4 * 60, min(d["lo"], m - PAD_MIN))
            d["hi"] = min(16 * 60, max(d["hi"], m + PAD_MIN))
    return {k: {**v, "symbols": sorted(v["symbols"])} for k, v in sorted(days.items())}


def missing_youtube_days(trades: Path, data: Path) -> Dict[str, Dict[str, object]]:
    """missing_days for the trades in his YouTube recaps (Data/ross_youtube/ross_youtube_trades.json)."""
    have = {(it.symbol, it.day) for it in scan_catalog(data, tz_name="America/New_York")}
    days: Dict[str, Dict[str, object]] = defaultdict(lambda: {"symbols": set(), "lo": DEFAULT_LO, "hi": DEFAULT_HI, "entries": 0})
    for v in (json.loads(trades.read_text()).get("videos") or {}).values():
        for t in v.get("trades") or []:
            day, sym = t.get("day"), t.get("symbol")
            if not (day and sym) or (sym, day) in have:
                continue
            d = days[day]
            d["symbols"].add(sym)
            d["entries"] += 1
            m = _minutes((t.get("entry") or {}).get("clock"))
            if m is not None:
                d["lo"] = max(4 * 60, min(d["lo"], m - PAD_MIN))
                d["hi"] = min(16 * 60, max(d["hi"], m + PAD_MIN))
    return {k: {**v, "symbols": sorted(v["symbols"])} for k, v in sorted(days.items())}


def _hhmm(m: int) -> str:
    return f"{m // 60:02d}:{m % 60:02d}:00"


def estimate(days: Dict[str, Dict[str, object]]) -> float:
    client = dd._require_databento().Historical()
    total = 0.0
    for day, d in days.items():
        if day < dd.DATABENTO_HISTORY_START:
            continue
        start, end = dd.SessionWindow(_hhmm(d["lo"]), _hhmm(d["hi"])).bounds(day)
        parts = [(dd.trades_dataset_for(day), "trades"), ("BATS.PITCH", "ohlcv-1s")]
        parts += [(ds, "mbp-10") for ds in ("XNAS.ITCH", "EDGX.PITCH", "BATS.PITCH")]
        for ds, schema in parts:
            try:
                total += client.metadata.get_cost(dataset=ds, schema=schema, symbols=d["symbols"], start=start, end=end)
            except Exception as e:  # noqa: BLE001 - one unresolvable symbol should not stop the quote
                print(f"  {day} {ds}/{schema}: {str(e).splitlines()[0]}")
    return total


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[1])
    ap.add_argument("--examples", default=str(datapaths.ROSS_LTA / "ross_lta_setup_examples.jsonl"))
    ap.add_argument("--youtube", default=None, metavar="TRADES_JSON",
                    help="Take the sessions from his YouTube recap trades instead of the archive labels.")
    ap.add_argument("--days", default=None, metavar="FILE",
                    help="JSON {day: [symbols]} to download instead of every missing day (e.g. a budgeted pick).")
    ap.add_argument("--out-dir", default=str(datapaths.DATABENTO_OUT))
    ap.add_argument("--estimate", action="store_true", help="Print the Databento cost quote and exit.")
    ap.add_argument("--skip-mbp10", action="store_true")
    ap.add_argument("--shard", default="0/1", help="i/n: take every n-th day starting at i, to run n downloads in parallel.")
    ap.add_argument("--log", default=None, help="JSON log of each day's result (default Data/ross_replays/download_log[.i].json).")
    args = ap.parse_args(argv)

    data = Path(args.out_dir)
    shard, n_shards = (int(x) for x in args.shard.split("/"))
    days = missing_youtube_days(Path(args.youtube), data) if args.youtube else missing_days(Path(args.examples), data)
    if args.days:
        pick = json.loads(Path(args.days).read_text())
        days = {k: {**v, "symbols": [s for s in v["symbols"] if s in pick[k]]} for k, v in days.items() if k in pick}
        days = {k: v for k, v in days.items() if v["symbols"]}
    days = {k: v for i, (k, v) in enumerate(days.items()) if i % n_shards == shard}
    if args.log is None:
        suffix = f".{shard}" if n_shards > 1 else ""
        args.log = str(datapaths.ROSS_REPLAYS_DIR / f"download_log{suffix}.json")
    too_old = [d for d in days if d < dd.DATABENTO_HISTORY_START]
    n_sym = sum(len(v["symbols"]) for v in days.values())
    print(f"{n_sym} missing Ross sessions on {len(days)} days ({len(too_old)} days predate Databento: {too_old})")
    if args.estimate:
        print(f"estimated cost: ${estimate(days):.2f}")
        return 0

    log_path = Path(args.log)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log: Dict[str, Dict[str, object]] = json.loads(log_path.read_text()) if log_path.exists() else {}
    for i, (day, d) in enumerate(days.items(), 1):
        if day in too_old:
            continue
        window = dd.SessionWindow(_hhmm(d["lo"]), _hhmm(d["hi"]))
        print(f"\n[{i}/{len(days)}] {day} {window.start_time}-{window.end_time} {d['symbols']}")
        t0 = time.time()
        try:
            dd.download_day(
                day=day, symbols=d["symbols"], out_dir=str(data), window=window,
                download_mbp10=not args.skip_mbp10,
            )
            status = "ok"
        except Exception as e:  # noqa: BLE001 - keep going; the log records what failed
            status = f"error: {type(e).__name__}: {str(e).splitlines()[0] if str(e) else ''}"
            print(f"  {status}")
        log[day] = {
            "symbols": d["symbols"], "window": [window.start_time, window.end_time],
            "trades_dataset": dd.trades_dataset_for(day), "status": status,
            "seconds": round(time.time() - t0, 1), "at": datetime.now(timezone.utc).isoformat(),
        }
        log_path.write_text(json.dumps(log, indent=1))
    bad = {k: v["status"] for k, v in log.items() if v["status"] != "ok"}
    print(f"\ndone; {len(bad)} day(s) failed: {bad}" if bad else "\ndone; every day downloaded")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
