"""
tools/build_ross_replays.py

Builds the scenarios for the "Recreate Ross's trade" drill: Ross Cameron's own long entries from
the Live Trading Archive that fall on a session this repo can replay, with his fills timed to the
second and checked against our tape.

Inputs
- Data/ross_lta/ross_lta_setup_examples.jsonl: one labeled entry per trade (setup, his words,
  trigger, stop, lesson). It splits his entries, which position accounting often merges.
- <archive>/data/round_trip_fills.csv: every fill read off his screen, with the tape time when
  one was matched. Used for the exact entry time and the exits.
- Data/ross_replays/ross_video_trades.json: trades checked frame by frame in his videos (entry
  second, true size and average cost off his positions window, each sale with his reason, his
  notes and exit rationale). A verified trade replaces the labeled entry it covers; labeled
  entries the video check found were not real trades are dropped.
- Data/ross_replays/ross_entry_seconds.json: the second each labeled entry filled, read by OCR off
  his screen (the moment his positions window or execution log showed the fill, against the clock
  on screen) and matched to its print on our tape when exactly one print fits. It times entries the
  archive fills miss, and overrides an archive anchor that disagrees with his screen.
- Data/ross_youtube/ross_youtube_trades.json: trades from his YouTube recaps, timed by the clock
  on his screen or the minute he narrated. Low-confidence and untimed ones are skipped, and so are
  times read off his chart crosshair; the archive's record of the same trade wins.

A fill's timestamp is kept only when it agrees with the clock on his screen (tape matching
occasionally lands on a different print with the same price and size). An entry is kept only when
its price traded on our tape within ENTRY_CHECK_S of its time, and any other fill whose price did
not; that drops OCR misreads and sessions where our data is incomplete.

Output: Data/ross_replays/ross_replays.json (proprietary course content: keep it out of git).

    python tools/build_ross_replays.py \
        --archive "../RCTrader/data/ross_archive/Ross Cameron Live Trading Archive"
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "Simulator"))

from DataCatalog import scan_catalog  # noqa: E402
import datapaths  # noqa: E402
import market_files  # noqa: E402

NS = 1_000_000_000
ET = ZoneInfo("America/New_York")
FIXED_PRICE_SCALE = 1_000_000_000

CLOCK_SLACK_S = 10      # a fill's timestamp may sit this far outside the clock shown on screen
ANCHOR_SLACK_S = 8      # a labeled HH:MM:SS entry matches a buy fill this close to it
MAX_TRADE_S = 600       # exits after this are a different trade
ENTRY_CHECK_S = 15
DUPLICATE_S = 5         # entries this close in the same stock are one trade
MIN_SHARES = 100        # smaller verified entries are test orders, not trades to copy
DUPLICATE_FILL_S = 3    # the same fill in round_trip_fills.csv and tape_fills.csv
MINUTE_CHECK_S = 60     # a narrated entry's price must trade within this of its minute
NARRATED_HALF_S = 30    # a narrated HH:MM:SS clock covers this either side
DEFAULT_ARCHIVE = datapaths.ROSS_ARCHIVE


def clock_ns(day: str, clock: Optional[str]) -> Optional[Tuple[int, int]]:
    """[lo, hi] real-clock ns covered by an 'HH:MM' or 'HH:MM:SS' screen clock."""
    if not clock:
        return None
    parts = str(clock).strip().split(":")
    try:
        h, m = int(parts[0]), int(parts[1])
        s = int(float(parts[2])) if len(parts) > 2 else None
    except (ValueError, IndexError):
        return None
    y, mo, d = (int(x) for x in day.split("-"))
    base = int(datetime(y, mo, d, h, m, s or 0, tzinfo=ET).timestamp()) * NS
    return (base, base + NS) if s is not None else (base, base + 60 * NS)


def _fill(day: str, clock: str, side: str, px_s: str, qty_s: str, ts_s: str, tape: bool) -> Optional[Dict[str, Any]]:
    win = clock_ns(day, clock)
    if win is None:
        return None
    try:
        px, qty = float(px_s), int(float(qty_s or 0))
    except ValueError:
        return None
    ts = None
    if ts_s:
        t = int(float(ts_s))
        if win[0] - CLOCK_SLACK_S * NS <= t <= win[1] + CLOCK_SLACK_S * NS:
            ts = t
    on_tape = tape and ts is not None
    precise = ts is not None and (tape or win[1] - win[0] <= NS)
    if ts is None:
        if win[1] - win[0] > NS:
            return None  # minute-only clock and no usable timestamp
        ts = win[0]
    return {"ts": ts, "side": side, "px": px, "qty": qty, "clock": clock, "tape": on_tape, "precise": precise}


def _same_fill(a: Dict[str, Any], b: Dict[str, Any]) -> bool:
    return (a["side"] == b["side"] and abs(a["px"] - b["px"]) < 0.005 and a["qty"] == b["qty"]
            and abs(a["ts"] - b["ts"]) <= DUPLICATE_FILL_S * NS)


def load_fills(archive: Path) -> Dict[Tuple[str, str], List[Dict[str, Any]]]:
    """
    (day, symbol) -> Ross's fills with a timestamp that agrees with his screen clock.

    round_trip_fills.csv holds the fills read off his screen during round-trip accounting;
    tape_fills.csv (when present) re-matches fills from his execution log to single prints
    ('exact') or a run of prints ('sweep') on the tape. A fill in both files is kept once.
    """
    out: Dict[Tuple[str, str], List[Dict[str, Any]]] = defaultdict(list)
    with open(archive / "data" / "round_trip_fills.csv", newline="") as fh:
        for r in csv.DictReader(fh):
            f = _fill(r["date"], r["clock"], r["side"], r["px"], r["qty"], r["ts"], r["tape"] == "True")
            if f:
                out[(r["date"], r["ticker"])].append(f)
    tape_csv = archive / "data" / "tape_fills.csv"
    if tape_csv.exists():
        with open(tape_csv, newline="") as fh:
            for r in csv.DictReader(fh):
                matched = r["how"] in ("exact", "sweep")
                f = _fill(r["date"], r["clock"], r["side"], r["px"], r["qty"], r["tape_ts"] if matched else "", matched)
                if f is None:
                    continue
                have = out[(r["date"], r["ticker"])]
                dup = next((g for g in have if _same_fill(f, g)), None)
                if dup is None:
                    have.append(f)
                elif f["tape"] and not dup["tape"]:
                    dup.update(ts=f["ts"], tape=True, precise=True)
    for v in out.values():
        v.sort(key=lambda f: f["ts"])
    return out


def anchor_buy(ex: Dict[str, Any], fills: List[Dict[str, Any]], day: str) -> Optional[Dict[str, Any]]:
    """The fill that opened this labeled entry: a buy at its clock and (when known) its price."""
    e = ex.get("entry") or {}
    win = clock_ns(day, e.get("clock"))
    if win is None:
        return None
    lo = win[0] - (ANCHOR_SLACK_S if win[1] - win[0] <= NS else CLOCK_SLACK_S) * NS
    hi = win[1] + (ANCHOR_SLACK_S if win[1] - win[0] <= NS else CLOCK_SLACK_S) * NS
    px = e.get("px")
    near = [
        f for f in fills
        if f["side"] == "B" and f["precise"] and lo <= f["ts"] <= hi
        and (px is None or abs(f["px"] - float(px)) <= max(0.03, 0.015 * float(px)))
    ]
    return min(near, key=lambda f: f["ts"]) if near else None


def load_tape(data: Path, day: str, symbol: str) -> Tuple[np.ndarray, np.ndarray]:
    tab = pq.read_table(
        market_files.resolve(data, day, market_files.TAPE), columns=["ts_event", "price"], filters=[("symbol", "=", symbol)],
    )
    ts = tab["ts_event"]
    if pa.types.is_timestamp(ts.type):
        ts = ts.cast(pa.timestamp("ns")).cast(pa.int64())
    px = tab["price"].to_numpy().astype(np.float64)
    if pa.types.is_integer(tab["price"].type):
        px = px / FIXED_PRICE_SCALE
    ts_a = ts.to_numpy().astype(np.int64)
    order = np.argsort(ts_a, kind="stable")
    return ts_a[order], px[order]


def traded_near(tape: Tuple[np.ndarray, np.ndarray], ts: int, px: float) -> bool:
    t, p = tape
    lo = int(np.searchsorted(t, ts - ENTRY_CHECK_S * NS))
    hi = int(np.searchsorted(t, ts + ENTRY_CHECK_S * NS))
    tol = max(0.02, 0.005 * px)
    return hi > lo and bool(np.any(np.abs(p[lo:hi] - px) <= tol))


def load_verified(path: Optional[Path]) -> Tuple[List[Dict[str, Any]], set]:
    """(video-verified trades, labeled example ids the video check rejected)."""
    if path is None or not Path(path).exists():
        return [], set()
    doc = json.loads(Path(path).read_text())
    trades, rejected = [], set()
    for vid, v in (doc.get("videos") or {}).items():
        for t in v.get("trades") or []:
            trades.append({**t, "video_id": vid})
        for x in v.get("not_traded") or []:
            m = re.match(r"\s*([\w-]+:\d+)", x if isinstance(x, str) else str(x.get("example_id") or ""))
            if m:
                rejected.add(m.group(1))
    return trades, rejected


def snap(day: str, clock: Optional[str], px: float, side: str, fills: List[Dict[str, Any]],
         tape: Tuple[np.ndarray, np.ndarray]) -> Tuple[Optional[int], str]:
    """
    A screen clock to an exact time: the tape-matched archive fill at that second and price, else
    the first print on our tape at that price inside the clock's window, else the window start.
    """
    win = clock_ns(day, clock)
    if win is None:
        return None, "none"
    tol = max(0.03, 0.015 * px)
    near = [f for f in fills if f["side"] == side and f["tape"] and win[0] - 2 * NS <= f["ts"] < win[1] + 2 * NS
            and abs(f["px"] - px) <= tol]
    if near:
        return int(min(near, key=lambda f: (abs(f["px"] - px), f["ts"]))["ts"]), "tape"
    t, p = tape
    lo, hi = int(np.searchsorted(t, win[0])), int(np.searchsorted(t, win[1]))
    hit = np.nonzero(np.abs(p[lo:hi] - px) <= max(0.02, 0.005 * px))[0]
    return (int(t[lo + hit[0]]) if hit.size else win[0]), "video"


def from_verified(v: Dict[str, Any], ex: Optional[Dict[str, Any]], fills: List[Dict[str, Any]],
                  tape: Tuple[np.ndarray, np.ndarray]) -> Optional[Dict[str, Any]]:
    day, e = v["day"], v.get("entry") or {}
    if e.get("px") is None or len(str(e.get("clock") or "").split(":")) < 3:
        return None  # the drill grades the entry to the second
    e_px = float(e["px"])
    t0, timing = snap(day, e["clock"], e_px, "B", fills, tape)
    if t0 is None or not traded_near(tape, t0, e_px):
        return None
    buys = [[t0, e_px, int(e.get("shares") or 0)]]
    for a in v.get("adds") or []:
        ts, _ = snap(day, a.get("clock"), float(a["px"]), "B", fills, tape) if a.get("px") is not None else (None, "")
        if ts is not None:
            buys.append([ts, float(a["px"]), int(a.get("shares") or 0)])
    exits = []
    for x in v.get("exits") or []:
        if x.get("px") is None:
            continue
        ts, _ = snap(day, x.get("clock"), float(x["px"]), "S", fills, tape)
        if ts is not None and ts >= t0:
            exits.append({"ts": ts, "px": float(x["px"]), "shares": int(x.get("shares") or 0),
                          "reason": x.get("reason")})
    exits.sort(key=lambda x: x["ts"])
    ex = ex or {}
    ctx = ex.get("context") or {}
    stop = v.get("stop") or {}
    return {
        "id": v.get("example_id") or f"{v['video_id']}:v{e['clock'].replace(':', '')}",
        "day": day,
        "symbol": v["symbol"],
        "session_start_ns": int(tape[0][0]),
        "entry_ts_ns": int(t0),
        "entry_px": round(e_px, 4),
        "entry_shares": int(e.get("shares") or 0) or None,
        "timing": timing,
        "verified": True,
        "video_id": v["video_id"],
        "buys": sorted(buys),
        "sells": [[x["ts"], x["px"], x["shares"]] for x in exits],
        "exits": exits,
        "setup_label": v.get("setup_label") or ex.get("setup_label"),
        "secondary_labels": v.get("secondary_labels") or ex.get("secondary_labels") or [],
        "setup": v.get("setup"),
        "his_setup_words": v.get("his_setup_words") or ex.get("his_setup_words"),
        "notes": v.get("notes"),
        "exit_rationale": v.get("exit_rationale"),
        "stop_px": stop.get("px"),
        "stop_basis": stop.get("basis"),
        "target": v.get("target") or ex.get("target"),
        "realized_pnl": v.get("realized_pnl"),
        "lesson": v.get("lesson") or ex.get("mistake_or_lesson"),
        "outcome": v.get("outcome") or ex.get("outcome"),
        "catalyst": ctx.get("catalyst"),
        "time_of_day": ctx.get("time_of_day"),
        "front_side": ctx.get("front_side"),
        "title": ex.get("title"),
        "confidence": v.get("confidence"),
    }


def load_seconds(path: Optional[Path]) -> Dict[str, Dict[str, Any]]:
    """example id -> {ts, px, qty, timing, source, video_id} for entries timed off his screen."""
    if path is None or not Path(path).exists():
        return {}
    out = {}
    for xid, s in (json.loads(Path(path).read_text()).get("entries") or {}).items():
        if s.get("entry_ts_ns") is None or s.get("px") is None or s.get("on_our_tape") is False:
            continue
        out[xid] = {"ts": int(s["entry_ts_ns"]), "px": float(s["px"]), "qty": int(s.get("qty") or 0),
                    "timing": "tape" if s.get("timing") == "tape" else "screen",
                    "source": s.get("source"), "video_id": s.get("video_id")}
    return out


def load_youtube(path: Optional[Path]) -> List[Dict[str, Any]]:
    """His YouTube recap trades, shaped like labeled entries, with the video they came from."""
    if path is None or not Path(path).exists():
        return []
    out = []
    for vid, v in (json.loads(Path(path).read_text()).get("videos") or {}).items():
        for t in v.get("trades") or []:
            if t.get("side", "long") != "long" or t.get("confidence") == "low" or not (t.get("day") and t.get("symbol")):
                continue
            e = t.get("entry") or {}
            if str(e.get("timing_evidence") or "").startswith("chart crosshair"):
                # where his cursor sits while he narrates matched his own timing too rarely to grade against
                e = {**e, "clock": None}
            stop = t.get("stop")
            out.append({
                "example_id": f"yt:{t['trade_id']}",
                "video_id": vid,
                "date": t["day"],
                "ticker": t["symbol"],
                "entry": {"clock": e.get("clock"), "px": e.get("px"), "qty": e.get("shares")},
                "exits": [{"clock": x.get("clock"), "px": x.get("px"), "qty": x.get("shares"), "reason": x.get("reason")}
                          for x in t.get("exits") or []],
                "stop": {"px": stop} if isinstance(stop, (int, float)) else {"basis": stop} if stop else {},
                "setup_label": t.get("setup_label"),
                "secondary_labels": t.get("secondary_labels") or [],
                "his_setup_words": t.get("his_setup_words"),
                "outcome": t.get("outcome"),
                "pnl_stated": t.get("realized_pnl"),
                "notes": t.get("notes"),
                "title": v.get("title"),
                "confidence": t.get("confidence"),
            })
    return out


def from_youtube(ex: Dict[str, Any], tape: Tuple[np.ndarray, np.ndarray]) -> Any:
    """A YouTube recap trade timed by the clock on his screen or the minute he narrated."""
    e = ex["entry"]
    if e.get("px") is None or not e.get("clock"):
        return "youtube_entry_untimed"
    if len(str(e["clock"]).split(":")) < 3:
        rec = from_narration(ex, tape)
    else:
        if not tape[0].size:
            return "second_entry_not_on_our_tape"
        t0, _ = snap(ex["date"], e["clock"], float(e["px"]), "B", [], tape)
        rec = from_seconds(ex, {"ts": t0, "px": float(e["px"]), "qty": int(e.get("qty") or 0), "timing": "screen",
                                "source": "youtube", "video_id": ex["video_id"]}, [], tape)
    if isinstance(rec, dict):
        rec.update(source="youtube", video_id=ex["video_id"], notes=ex.get("notes"))
    return rec


def narrated_exits(ex: Dict[str, Any], day: str, after: int, clamp: bool = False) -> Tuple[List[Dict[str, Any]], List[str]]:
    """
    (exits timed by the minute he narrated, the reasons of exits with no clock or price). With
    clamp, an exit narrated in the entry's own minute starts at the entry instead of before it.
    """
    exits, untimed = [], []
    for x in ex.get("exits") or []:
        xw = narrated_window(day, x.get("clock"))
        reason = str(x.get("reason") or "").strip()
        if xw is None or x.get("px") is None or xw[1] < after:
            if reason:
                untimed.append(reason[0].upper() + reason[1:])
            continue
        exits.append({"ts": max(xw[0], after) if clamp else xw[0], "ts_hi": xw[1], "px": float(x["px"]),
                      "shares": int(x.get("qty") or 0),
                      "reason": reason or None})
    exits.sort(key=lambda x: x["ts"])
    return exits, untimed


def from_seconds(ex: Dict[str, Any], s: Dict[str, Any], fills: List[Dict[str, Any]],
                 tape: Tuple[np.ndarray, np.ndarray]) -> Any:
    """
    A labeled entry timed to the second off his screen: a record, or the reason it was dropped.
    Exits are his archive fills after it when there are any, else the minutes he narrated.
    """
    day, t0, e_px = ex["date"], s["ts"], s["px"]
    if not traded_near(tape, t0, e_px):
        return "second_entry_not_on_our_tape"
    seg = [f for f in fills if t0 <= f["ts"] < t0 + MAX_TRADE_S * NS and traded_near(tape, f["ts"], f["px"])]
    sells = [[int(f["ts"]), f["px"], f["qty"]] for f in seg if f["side"] == "S"]
    exits: List[Dict[str, Any]] = []
    untimed: List[str] = []
    exit_precision = "second"
    if not sells:
        exits, untimed = narrated_exits(ex, day, t0, clamp=True)
        sells = [[x["ts"], x["px"], x["shares"]] for x in exits]
        exit_precision = "minute"
    e = ex.get("entry") or {}
    ctx = ex.get("context") or {}
    stop = ex.get("stop") or {}
    return {
        "id": ex["example_id"],
        "day": day,
        "symbol": ex["ticker"],
        "session_start_ns": int(tape[0][0]),
        "entry_ts_ns": int(t0),
        "entry_px": round(e_px, 4),
        "entry_shares": s["qty"] or int(e.get("qty") or 0) or None,
        "timing": s["timing"],
        "precision": "second",
        "entry_source": s["source"],
        "exit_precision": exit_precision,
        "video_id": s.get("video_id"),
        "buys": [[int(t0), e_px, s["qty"]]],
        "sells": sells,
        "exits": exits,
        "untimed_exits": untimed,
        "setup_label": ex.get("setup_label"),
        "secondary_labels": ex.get("secondary_labels") or [],
        "his_setup_words": ex.get("his_setup_words"),
        "trigger": ex.get("trigger"),
        "confirmation_cues": ex.get("confirmation_cues") or [],
        "stop_px": stop.get("px"),
        "stop_basis": stop.get("basis"),
        "target": ex.get("target"),
        "management": ex.get("management"),
        "lesson": ex.get("mistake_or_lesson"),
        "outcome": ex.get("outcome"),
        "pnl_stated": ex.get("pnl_stated"),
        "catalyst": ctx.get("catalyst"),
        "time_of_day": ctx.get("time_of_day"),
        "front_side": ctx.get("front_side"),
        "title": ex.get("title"),
        "confidence": ex.get("confidence"),
    }


def narrated_window(day: str, clock: Optional[str]) -> Optional[Tuple[int, int]]:
    """The span a narrated clock covers: its minute, or NARRATED_HALF_S either side of a narrated second."""
    win = clock_ns(day, clock)
    if win is None:
        return None
    if win[1] - win[0] <= NS:
        return win[0] - NARRATED_HALF_S * NS, win[0] + NARRATED_HALF_S * NS
    return win


def from_narration(ex: Dict[str, Any], tape: Tuple[np.ndarray, np.ndarray]) -> Any:
    """
    A labeled entry with no fill to time it, timed by the clock he narrated: a record with
    precision "minute", or the reason it was dropped.
    """
    day, e = ex["date"], ex.get("entry") or {}
    win = narrated_window(day, e.get("clock"))
    if win is None or e.get("px") is None:
        return "no_timed_entry_fill"
    e_px = float(e["px"])
    t, p = tape
    if not t.size or win[1] < t[0]:
        return "narrated_entry_before_our_tape"
    lo_i = int(np.searchsorted(t, win[0] - MINUTE_CHECK_S * NS))
    hi_i = int(np.searchsorted(t, win[1] + MINUTE_CHECK_S * NS))
    if not (hi_i > lo_i and np.any(np.abs(p[lo_i:hi_i] - e_px) <= max(0.03, 0.01 * e_px))):
        return "narrated_entry_not_on_our_tape"
    exits, untimed = narrated_exits(ex, day, win[0])
    ctx = ex.get("context") or {}
    stop = ex.get("stop") or {}
    return {
        "id": ex["example_id"],
        "day": day,
        "symbol": ex["ticker"],
        "session_start_ns": int(t[0]),
        "entry_ts_ns": int(win[0]),
        "entry_window_ns": [int(win[0]), int(win[1])],
        "entry_px": round(e_px, 4),
        "entry_shares": int(e.get("qty") or 0) or None,
        "timing": "minute",
        "precision": "minute",
        "buys": [[int(win[0]), e_px, int(e.get("qty") or 0)]],
        "sells": [[x["ts"], x["px"], x["shares"]] for x in exits],
        "exits": exits,
        "untimed_exits": untimed,
        "setup_label": ex.get("setup_label"),
        "secondary_labels": ex.get("secondary_labels") or [],
        "his_setup_words": ex.get("his_setup_words"),
        "trigger": ex.get("trigger"),
        "confirmation_cues": ex.get("confirmation_cues") or [],
        "stop_px": stop.get("px"),
        "stop_basis": stop.get("basis"),
        "target": ex.get("target"),
        "management": ex.get("management"),
        "lesson": ex.get("mistake_or_lesson"),
        "outcome": ex.get("outcome"),
        "pnl_stated": ex.get("pnl_stated"),
        "catalyst": ctx.get("catalyst"),
        "time_of_day": ctx.get("time_of_day"),
        "front_side": ctx.get("front_side"),
        "title": ex.get("title"),
        "confidence": ex.get("confidence"),
    }


def build(archive: Path, data: Path, examples_path: Path, verified_path: Optional[Path] = None,
          seconds_path: Optional[Path] = None,
          youtube_path: Optional[Path] = None) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    have = {(it.symbol, it.day) for it in scan_catalog(data, tz_name="America/New_York")}
    fills = load_fills(archive)
    examples = [json.loads(line) for line in examples_path.open()]
    verified, rejected = load_verified(verified_path)
    seconds = load_seconds(seconds_path)
    covered = {v["example_id"] for v in verified if v.get("example_id")} | rejected
    own = [
        x for x in examples
        if x.get("is_own_trade") and x.get("side") == "long" and x.get("date") and x.get("ticker")
    ]
    stats: Dict[str, Any] = {"own_long_dated": len(own), "dropped": defaultdict(int)}
    missing: Dict[Tuple[str, str], int] = defaultdict(int)
    by_session: Dict[Tuple[str, str], List[Tuple[Dict[str, Any], Dict[str, Any]]]] = defaultdict(list)
    minute_rows: List[Dict[str, Any]] = []
    second_rows: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
    for ex in own:
        day, sym = ex["date"], ex["ticker"]
        if (sym, day) not in have:
            missing[(day, sym)] += 1
            stats["dropped"]["no_local_session"] += 1
            continue
        if ex["example_id"] in covered:
            stats["dropped"]["video_checked" if ex["example_id"] not in rejected else "video_not_a_trade"] += 1
            continue
        a = anchor_buy(ex, fills.get((day, sym)) or [], day)
        s = seconds.get(ex["example_id"])
        if s is not None and (a is None or abs(a["ts"] - s["ts"]) > DUPLICATE_S * NS):
            # his screen shows when this entry filled; an archive anchor elsewhere is a different fill
            second_rows.append((ex, s))
            continue
        if a is None:
            minute_rows.append(ex)
            continue
        by_session[(day, sym)].append((ex, a))

    tapes: Dict[Tuple[str, str], Tuple[np.ndarray, np.ndarray]] = {}

    def tape_for(day: str, sym: str) -> Tuple[np.ndarray, np.ndarray]:
        if (day, sym) not in tapes:
            tapes[(day, sym)] = load_tape(data, day, sym)
        return tapes[(day, sym)]

    by_id = {x["example_id"]: x for x in examples}
    out: List[Dict[str, Any]] = []
    for v in verified:
        if v.get("side", "long") != "long":
            stats["dropped"]["video_short"] += 1
            continue
        if v.get("confidence") == "low" or int((v.get("entry") or {}).get("shares") or 0) < MIN_SHARES:
            stats["dropped"]["video_entry_not_shown_or_tiny"] += 1
            continue
        if (v["symbol"], v["day"]) not in have:
            stats["dropped"]["no_local_session"] += 1
            continue
        rec = from_verified(v, by_id.get(v.get("example_id")), fills.get((v["day"], v["symbol"])) or [],
                            tape_for(v["day"], v["symbol"]))
        if rec is None:
            stats["dropped"]["video_entry_not_on_our_tape"] += 1
            continue
        out.append(rec)

    for (day, sym), rows in sorted(by_session.items()):
        tape = tape_for(day, sym)
        rows.sort(key=lambda r: r[1]["ts"])
        uniq: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        for ex, a in rows:
            if uniq and uniq[-1][1] is a:
                stats["dropped"]["same_entry_twice"] += 1
                continue
            uniq.append((ex, a))
        for i, (ex, a) in enumerate(uniq):
            t0 = a["ts"]
            t_next = uniq[i + 1][1]["ts"] if i + 1 < len(uniq) else t0 + MAX_TRADE_S * NS
            t_end = min(t_next, t0 + MAX_TRADE_S * NS)
            # His execution log keeps old rows on screen, so OCR re-reads stale fills at later clocks.
            seg = [f for f in fills[(day, sym)] if t0 <= f["ts"] < t_end and traded_near(tape, f["ts"], f["px"])]
            buys = [f for f in seg if f["side"] == "B"]
            sells = [f for f in seg if f["side"] == "S"]
            if not traded_near(tape, t0, a["px"]):
                stats["dropped"]["entry_not_on_our_tape"] += 1
                continue
            opening = [f for f in buys if f["ts"] <= t0 + 3 * NS] or [a]
            q = sum(max(1, f["qty"]) for f in opening)
            entry_px = sum(f["px"] * max(1, f["qty"]) for f in opening) / q
            ctx = ex.get("context") or {}
            stop = ex.get("stop") or {}
            out.append({
                "id": ex["example_id"],
                "day": day,
                "symbol": sym,
                "session_start_ns": int(tape[0][0]),
                "entry_ts_ns": int(t0),
                "entry_px": round(entry_px, 4),
                "timing": "tape" if a["tape"] else "screen",
                "buys": [[int(f["ts"]), f["px"], f["qty"]] for f in buys],
                "sells": [[int(f["ts"]), f["px"], f["qty"]] for f in sells],
                "setup_label": ex.get("setup_label"),
                "secondary_labels": ex.get("secondary_labels") or [],
                "his_setup_words": ex.get("his_setup_words"),
                "trigger": ex.get("trigger"),
                "confirmation_cues": ex.get("confirmation_cues") or [],
                "stop_px": stop.get("px"),
                "stop_basis": stop.get("basis"),
                "target": ex.get("target"),
                "management": ex.get("management"),
                "lesson": ex.get("mistake_or_lesson"),
                "outcome": ex.get("outcome"),
                "catalyst": ctx.get("catalyst"),
                "time_of_day": ctx.get("time_of_day"),
                "front_side": ctx.get("front_side"),
                "title": ex.get("title"),
                "confidence": ex.get("confidence"),
            })
    for ex, s in second_rows:
        rec = from_seconds(ex, s, fills.get((ex["date"], ex["ticker"])) or [], tape_for(ex["date"], ex["ticker"]))
        if isinstance(rec, str):
            stats["dropped"][rec] += 1
            continue
        out.append(rec)
    for ex in minute_rows:
        rec = from_narration(ex, tape_for(ex["date"], ex["ticker"]))
        if isinstance(rec, str):
            stats["dropped"][rec] += 1
            continue
        out.append(rec)
    youtube = load_youtube(youtube_path)
    stats["youtube_long"] = len(youtube)
    for ex in youtube:
        day, sym = ex["date"], ex["ticker"]
        if (sym, day) not in have:
            missing[(day, sym)] += 1
            stats["dropped"]["no_local_session"] += 1
            continue
        rec = from_youtube(ex, tape_for(day, sym))
        if isinstance(rec, str):
            stats["dropped"][rec] += 1
            continue
        out.append(rec)

    # Two clips of the same trade, or a labeled entry the video check missed: keep the verified one,
    # a fill-timed entry over a narrated one, and the archive over a YouTube recap of the same trade.
    rank = {"high": 0, "medium": 1, "low": 2}
    out.sort(key=lambda r: (not r.get("verified"), r.get("precision") == "minute", r.get("source") == "youtube",
                            rank.get(str(r.get("confidence")), 3)))
    kept: List[Dict[str, Any]] = []
    for r in out:
        lo, hi = r.get("entry_window_ns") or (r["entry_ts_ns"], r["entry_ts_ns"])
        slack = (MINUTE_CHECK_S if r.get("precision") == "minute" else DUPLICATE_S) * NS
        if any(k["day"] == r["day"] and k["symbol"] == r["symbol"]
               and lo - slack <= k["entry_ts_ns"] <= hi + slack for k in kept):
            stats["dropped"]["duplicate_entry"] += 1
            continue
        kept.append(r)
    out = sorted(kept, key=lambda r: (r["day"], r["symbol"], r["entry_ts_ns"]))
    stats["kept"] = len(out)
    stats["video_verified"] = sum(1 for r in out if r.get("verified"))
    stats["minute_timed"] = sum(1 for r in out if r.get("precision") == "minute")
    stats["screen_timed"] = sum(1 for r in out if r.get("entry_source"))
    stats["youtube"] = sum(1 for r in out if r.get("source") == "youtube")
    stats["sessions"] = len({(r["day"], r["symbol"]) for r in out})
    stats["dropped"] = dict(stats["dropped"])
    stats["missing_sessions"] = [
        {"day": d, "symbol": s, "entries": n} for (d, s), n in sorted(missing.items(), key=lambda kv: (-kv[1], kv[0]))
    ]
    return out, stats


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[1])
    ap.add_argument("--archive", default=str(DEFAULT_ARCHIVE))
    ap.add_argument("--data-dir", default=str(datapaths.DATABENTO_OUT))
    ap.add_argument("--examples", default=str(datapaths.ROSS_LTA / "ross_lta_setup_examples.jsonl"))
    ap.add_argument("--verified", default=str(datapaths.ROSS_REPLAYS_DIR / "ross_video_trades.json"))
    ap.add_argument("--seconds", default=str(datapaths.ROSS_REPLAYS_DIR / "ross_entry_seconds.json"))
    ap.add_argument("--youtube", default=str(datapaths.ROSS_YOUTUBE / "ross_youtube_trades.json"))
    ap.add_argument("--out", default=str(datapaths.ROSS_REPLAYS_DIR / "ross_replays.json"))
    args = ap.parse_args(argv)
    trades, stats = build(Path(args.archive), Path(args.data_dir), Path(args.examples), Path(args.verified),
                          Path(args.seconds), Path(args.youtube))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"version": 1, "trades": trades, "stats": stats}, indent=1))
    print(f"{stats['kept']} replayable Ross entries across {stats['sessions']} sessions "
          f"({stats['video_verified']} verified on video, {stats['screen_timed']} timed off his screen, "
          f"{stats['minute_timed']} only to the minute, {stats['youtube']} from his YouTube recaps) -> {out}")
    print(f"dropped: {stats['dropped']}")
    miss = stats["missing_sessions"]
    if miss:
        print(f"{len(miss)} dated Ross sessions are not downloaded; the ones with the most entries:")
        for m in miss[:15]:
            print(f"  {m['day']} {m['symbol']} ({m['entries']} entries)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
