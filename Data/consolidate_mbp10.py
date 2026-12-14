# consolidate_mbp10.py
# pip install pyarrow numpy

"""
Build a true consolidated MBP-10 book from per-venue Databento MBP-10 data.

Why this exists
---------------
`download_day_databento.py` fetched `mbp-10` from three venues (XNAS.ITCH, EDGX.PITCH,
BATS.PITCH) and combined them with `_merge_parquets_concat_columns`, which concatenates *rows*.
That is not a consolidated book, and it is not even time-ordered: the output is venue 1's whole
session, then venue 2's whole session, then venue 3's.

The Simulator assumes `mbp_ts` is sorted -- `_book_at_or_before` does `_bisect_right(day.mbp_ts,
ts_ns)` and the replay stream does `_bisect_left(mbp_ts, start_ts_ns)` and then walks forward by
index. Against three concatenated runs, the bisect result is meaningless and replay breaks the
moment it crosses a run boundary, because every remaining event is suddenly timestamped hours in
the past. Every symbol in an affected file shows exactly two backward time jumps.

What consolidation means here
-----------------------------
Each input row is one venue's full top-10 snapshot at a point in time. So we replay all venues'
events in true timestamp order, keep the last known book for each venue, and after every event
recompute the merged view: sum resting size at equal prices across venues, then keep the 10 best
distinct prices per side. That is the same price-aggregation rule the IBKR recorder applies to
per-market-maker depth rows, so both data sources produce books that mean the same thing.

A venue's book persists until that venue next reports, which is correct -- resting orders do not
vanish because another venue printed. Venues that have not reported yet contribute nothing.

One irreducible limitation: an MBP-10 input only reveals each venue's own top 10, so once the
merged book is deeper than any single venue's visible depth, the deepest consolidated levels
understate true resting size. Fixing that would require MBP-full (order-by-order) input.

Repairing existing files
------------------------
The already-combined files no longer carry `publisher_id` -- the row concatenation dropped it --
so venues cannot be identified directly. They can be recovered structurally: within one symbol
each venue's rows are internally sorted, so every backward time jump is a venue boundary. That is
what --repair uses, and it means existing captures can be fixed without re-downloading.

Examples
--------
    # Repair one already-combined day in place (originals are backed up)
    python Data/consolidate_mbp10.py --repair --day 2025-09-03

    # Repair every affected day found in the data directory
    python Data/consolidate_mbp10.py --repair --all

    # Check which days are affected, changing nothing
    python Data/consolidate_mbp10.py --check --all

    # Consolidate fresh per-venue downloads into one file
    python Data/consolidate_mbp10.py --venues XNAS.parquet EDGX.parquet BATS.parquet --out combined.parquet
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
import market_files  # noqa: E402
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR_DEFAULT = datapaths.DATABENTO_OUT

BOOK_DEPTH = 10
PRICE_DP = 6  # equities price ticks never need more; guards float representation noise

BID_PX_COLS = [f"bid_px_{i:02d}" for i in range(BOOK_DEPTH)]
BID_SZ_COLS = [f"bid_sz_{i:02d}" for i in range(BOOK_DEPTH)]
ASK_PX_COLS = [f"ask_px_{i:02d}" for i in range(BOOK_DEPTH)]
ASK_SZ_COLS = [f"ask_sz_{i:02d}" for i in range(BOOK_DEPTH)]
LADDER_COLS = BID_PX_COLS + BID_SZ_COLS + ASK_PX_COLS + ASK_SZ_COLS
MBP10_COLS = ["ts_event", "symbol"] + LADDER_COLS

# Byte-identical to what Databento writes, so consolidated output stays a drop-in replacement.
MBP10_SCHEMA = pa.schema(
    [("ts_event", pa.timestamp("ns", tz="UTC")), ("symbol", pa.string())]
    + [(c, pa.float64()) for c in BID_PX_COLS]
    + [(c, pa.uint32()) for c in BID_SZ_COLS]
    + [(c, pa.float64()) for c in ASK_PX_COLS]
    + [(c, pa.uint32()) for c in ASK_SZ_COLS]
)


def _log(msg: str) -> None:
    print(msg, flush=True)


# ----------------------------------------------------------------------------------------------
# Core consolidation
# ----------------------------------------------------------------------------------------------

Levels = Dict[float, int]


def _venue_levels(px_row: np.ndarray, sz_row: np.ndarray) -> Levels:
    """Turn one venue's ladder row into {price: size}, dropping empty levels."""
    out: Levels = {}
    for p, s in zip(px_row, sz_row):
        size = int(s)
        if size <= 0 or not np.isfinite(p):
            continue
        price = round(float(p), PRICE_DP)
        out[price] = out.get(price, 0) + size
    return out


def _merge_levels(states: Sequence[Levels], *, descending: bool, depth: int) -> List[Tuple[float, int]]:
    """Sum size at equal prices across venues and keep the `depth` best distinct prices."""
    if len(states) == 1:
        acc = states[0]
    else:
        acc = {}
        for state in states:
            for price, size in state.items():
                acc[price] = acc.get(price, 0) + size
    if not acc:
        return []
    prices = sorted(acc, reverse=descending)[:depth]
    return [(p, acc[p]) for p in prices]


def consolidate_events(
    ts: np.ndarray,
    venue: np.ndarray,
    bid_px: np.ndarray,
    bid_sz: np.ndarray,
    ask_px: np.ndarray,
    ask_sz: np.ndarray,
    order: np.ndarray,
    *,
    n_venues: int,
    depth: int = BOOK_DEPTH,
) -> Iterator[Tuple[int, List[Tuple[float, int]], List[Tuple[float, int]]]]:
    """
    Replay per-venue snapshots in timestamp order, yielding consolidated book states.

    Yields (ts_ns, bid_levels, ask_levels) only when the merged top-`depth` actually changed. A
    venue update that only moves size below the consolidated cutoff is invisible to the Simulator,
    so emitting a row for it would just inflate the file.
    """
    bid_state: List[Levels] = [{} for _ in range(n_venues)]
    ask_state: List[Levels] = [{} for _ in range(n_venues)]
    prev: Optional[Tuple[Any, ...]] = None

    for i in order:
        v = int(venue[i])
        bid_state[v] = _venue_levels(bid_px[i], bid_sz[i])
        ask_state[v] = _venue_levels(ask_px[i], ask_sz[i])

        bids = _merge_levels(bid_state, descending=True, depth=depth)
        asks = _merge_levels(ask_state, descending=False, depth=depth)

        key = (tuple(bids), tuple(asks))
        if key == prev:
            continue
        prev = key
        yield int(ts[i]), bids, asks


# ----------------------------------------------------------------------------------------------
# Reading inputs
# ----------------------------------------------------------------------------------------------


def symbols_in(path: Path) -> List[str]:
    pf = pq.ParquetFile(path)
    if "symbol" not in pf.schema.names:
        raise ValueError(f"{path.name} has no 'symbol' column")
    seen: set = set()
    for batch in pf.iter_batches(columns=["symbol"], batch_size=1 << 17):
        seen.update(batch.column(0).cast(pa.string()).to_pylist())
    return sorted(s for s in seen if s)


def _read_symbol(path: Path, symbol: str) -> Optional[Dict[str, np.ndarray]]:
    tab = pq.read_table(path, columns=MBP10_COLS, filters=[("symbol", "=", symbol)])
    if tab.num_rows == 0:
        return None
    ts = tab["ts_event"]
    if pa.types.is_timestamp(ts.type):
        ts = ts.cast(pa.int64())
    return {
        "ts": ts.to_numpy(zero_copy_only=False).astype(np.int64),
        "bid_px": np.column_stack([tab[c].to_numpy(zero_copy_only=False).astype(np.float64) for c in BID_PX_COLS]),
        "bid_sz": np.column_stack([tab[c].to_numpy(zero_copy_only=False).astype(np.int64) for c in BID_SZ_COLS]),
        "ask_px": np.column_stack([tab[c].to_numpy(zero_copy_only=False).astype(np.float64) for c in ASK_PX_COLS]),
        "ask_sz": np.column_stack([tab[c].to_numpy(zero_copy_only=False).astype(np.int64) for c in ASK_SZ_COLS]),
    }


def split_runs(ts: np.ndarray) -> np.ndarray:
    """
    Label each row with the venue it came from, recovered from backward time jumps.

    Row concatenation leaves each venue's rows internally sorted and contiguous, so a timestamp
    that moves backwards can only be the start of the next venue's block.
    """
    venue = np.zeros(len(ts), dtype=np.int16)
    if len(ts) < 2:
        return venue
    for k, boundary in enumerate(np.flatnonzero(ts[1:] < ts[:-1]) + 1):
        venue[boundary:] = k + 1
    return venue


def detect_runs(path: Path) -> Dict[str, int]:
    """Per-symbol count of concatenated venue blocks. Anything above 1 means the file is broken."""
    out: Dict[str, int] = {}
    for symbol in symbols_in(path):
        data = _read_symbol(path, symbol)
        if data is None:
            continue
        out[symbol] = int(split_runs(data["ts"]).max()) + 1
    return out


# ----------------------------------------------------------------------------------------------
# Writing output
# ----------------------------------------------------------------------------------------------


class _BatchWriter:
    """
    Streaming parquet writer.

    Consolidation runs symbol by symbol so memory stays bounded on multi-million-row days, and
    symbols are written as contiguous blocks. The Simulator reads one symbol at a time via
    predicate pushdown, which preserves file order, so contiguous-and-sorted per symbol is exactly
    the guarantee it needs.
    """

    def __init__(self, path: Path, *, batch_rows: int = 200_000):
        self.path = path
        self.batch_rows = batch_rows
        self._writer = pq.ParquetWriter(path, MBP10_SCHEMA)
        self._reset()
        self.rows = 0

    def _reset(self) -> None:
        self._ts: List[int] = []
        self._sym: List[str] = []
        self._lad: List[List[Any]] = [[] for _ in LADDER_COLS]

    @property
    def total_rows(self) -> int:
        """Rows written plus rows still buffered."""
        return self.rows + len(self._ts)

    def add(self, ts: int, symbol: str, bids: Sequence[Tuple[float, int]], asks: Sequence[Tuple[float, int]]) -> None:
        self._ts.append(ts)
        self._sym.append(symbol)
        for j in range(BOOK_DEPTH):
            b = bids[j] if j < len(bids) else (None, 0)
            a = asks[j] if j < len(asks) else (None, 0)
            self._lad[j].append(b[0])
            self._lad[BOOK_DEPTH + j].append(b[1])
            self._lad[2 * BOOK_DEPTH + j].append(a[0])
            self._lad[3 * BOOK_DEPTH + j].append(a[1])
        if len(self._ts) >= self.batch_rows:
            self.flush()

    def flush(self) -> None:
        if not self._ts:
            return
        arrays = [
            pa.array(self._ts, type=pa.int64()).cast(pa.timestamp("ns", tz="UTC")),
            pa.array(self._sym, type=pa.string()),
        ] + [pa.array(col, type=MBP10_SCHEMA.field(name).type) for col, name in zip(self._lad, LADDER_COLS)]
        self._writer.write_table(pa.Table.from_arrays(arrays, schema=MBP10_SCHEMA))
        self.rows += len(self._ts)
        self._reset()

    def close(self) -> None:
        try:
            self.flush()
        finally:
            self._writer.close()


# ----------------------------------------------------------------------------------------------
# Entry points
# ----------------------------------------------------------------------------------------------


def consolidate(
    sources: Sequence[Path],
    out_path: Path,
    *,
    depth: int = BOOK_DEPTH,
    from_runs: bool = False,
    quiet: bool = False,
) -> Path:
    """
    Consolidate MBP-10 input into one time-ordered book file.

    With `from_runs`, a single already-concatenated source is used and venues are recovered from
    its backward time jumps. Otherwise each source path is treated as one venue.
    """
    sources = [p for p in sources if p.exists()]
    if not sources:
        raise FileNotFoundError("No MBP-10 inputs found.")
    if from_runs and len(sources) != 1:
        raise ValueError("--repair consolidates exactly one already-combined file.")

    all_symbols: List[str] = []
    for src in sources:
        for sym in symbols_in(src):
            if sym not in all_symbols:
                all_symbols.append(sym)
    if not all_symbols:
        raise ValueError(f"No symbols found in {[p.name for p in sources]}")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(out_path.suffix + ".tmp")
    writer = _BatchWriter(tmp)
    try:
        for symbol in sorted(all_symbols):
            per_venue = [d for d in (_read_symbol(src, symbol) for src in sources) if d is not None]
            if not per_venue:
                continue

            if from_runs:
                data = per_venue[0]
                venue = split_runs(data["ts"])
                ts, bid_px, bid_sz, ask_px, ask_sz = (
                    data["ts"], data["bid_px"], data["bid_sz"], data["ask_px"], data["ask_sz"],
                )
            else:
                venue = np.concatenate(
                    [np.full(len(d["ts"]), i, dtype=np.int16) for i, d in enumerate(per_venue)]
                )
                ts = np.concatenate([d["ts"] for d in per_venue])
                bid_px = np.concatenate([d["bid_px"] for d in per_venue])
                bid_sz = np.concatenate([d["bid_sz"] for d in per_venue])
                ask_px = np.concatenate([d["ask_px"] for d in per_venue])
                ask_sz = np.concatenate([d["ask_sz"] for d in per_venue])

            n_venues = int(venue.max()) + 1
            # Stable sort keeps each venue's own event order intact where timestamps tie.
            order = np.argsort(ts, kind="stable")

            before = writer.total_rows
            for ev_ts, bids, asks in consolidate_events(
                ts, venue, bid_px, bid_sz, ask_px, ask_sz, order, n_venues=n_venues, depth=depth
            ):
                writer.add(ev_ts, symbol, bids, asks)
            after = writer.total_rows
            if not quiet:
                _log(f"  {symbol:<8} {len(ts):>9,} venue events from {n_venues} venue(s) -> {after - before:>9,} consolidated rows")
    except BaseException:
        writer.close()
        tmp.unlink(missing_ok=True)
        raise
    writer.close()
    tmp.replace(out_path)
    if not quiet:
        _log(f"  wrote {out_path.name} ({writer.rows:,} rows)")
    return out_path


def verify(path: Path) -> bool:
    """Confirm every symbol is sorted ascending, which is what the Simulator's bisects require."""
    ok = True
    for symbol in symbols_in(path):
        data = _read_symbol(path, symbol)
        if data is None:
            continue
        ts = data["ts"]
        jumps = int(np.count_nonzero(ts[1:] < ts[:-1]))
        if jumps:
            _log(f"  FAIL {symbol}: {jumps} backward time jump(s)")
            ok = False
    return ok


def _day_files(data_dir: Path, *, for_repair: bool = False) -> Dict[str, Path]:
    out: Dict[str, Path] = {}
    for day, _, path in market_files.discover(data_dir, market_files.BOOK):
        # Preserve legacy discovery. Only the combined Databento product can
        # represent the concatenated venue runs this repair knows how to fix.
        if market_files.parse(path).source not in (None, market_files.DEPTH):
            continue
        # Replacing a link would separate it from the other copy of the book.
        if for_repair and (path.is_symlink() or path.stat().st_nlink > 1):
            _log(f"Skipping linked book: {path}")
            continue
        out[day] = path
    return out


def repair_day(path: Path, *, depth: int = BOOK_DEPTH, keep_backup: bool = True) -> Optional[bool]:
    """Returns None if the file needed no repair, else whether the rewrite verified clean."""
    runs = detect_runs(path)
    worst = max(runs.values(), default=1)
    _log(f"{path.name}: venue blocks per symbol -> {runs}")
    if worst <= 1:
        _log("  already time-ordered; nothing to repair")
        return None

    if keep_backup:
        backup = path.with_suffix(path.suffix + ".preconsolidation.bak")
        if not backup.exists():
            shutil.copy2(path, backup)
            _log(f"  backed up original to {backup.name}")

    consolidate([path], path, depth=depth, from_runs=True)
    _log("  verifying...")
    return verify(path)


def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(
        description="Build a true consolidated MBP-10 book from per-venue Databento data.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--data-dir", type=Path, default=DATA_DIR_DEFAULT)
    p.add_argument("--day", default="", help="Single day YYYY-MM-DD to process")
    p.add_argument("--all", action="store_true", help="Process every day in --data-dir")
    p.add_argument("--repair", action="store_true", help="Rewrite the combined file in place")
    p.add_argument("--check", action="store_true", help="Report which days are affected, change nothing")
    p.add_argument("--venues", type=Path, nargs="+", default=None, help="Per-venue MBP-10 files to consolidate")
    p.add_argument("--out", type=Path, default=None, help="Output path when using --venues")
    p.add_argument("--depth", type=int, default=BOOK_DEPTH, help="Consolidated price levels per side")
    p.add_argument("--no-backup", dest="backup", action="store_false", help="Skip the .bak copy on repair")
    args = p.parse_args(argv)

    if args.venues:
        if not args.out:
            _log("--venues requires --out")
            return 2
        consolidate(args.venues, args.out, depth=args.depth)
        return 0 if verify(args.out) else 1

    days = _day_files(args.data_dir, for_repair=args.repair and not args.check)
    if args.day:
        if args.day not in days:
            _log(f"No eligible MBP-10 file for {args.day} in {args.data_dir}")
            return 2
        days = {args.day: days[args.day]}
    elif not args.all:
        _log("Pass --day YYYY-MM-DD, --all, or --venues. See --help.")
        return 2

    if args.check:
        affected = []
        for day, path in days.items():
            runs = detect_runs(path)
            worst = max(runs.values(), default=1)
            flag = "BROKEN" if worst > 1 else "ok"
            _log(f"{day}: {flag} (max {worst} venue blocks per symbol) {runs}")
            if worst > 1:
                affected.append(day)
        _log(f"\n{len(affected)} of {len(days)} day(s) need repair: {affected}")
        return 1 if affected else 0

    if not args.repair:
        _log("Nothing to do: pass --repair to rewrite, or --check to inspect.")
        return 2

    failed: List[str] = []
    repaired: List[str] = []
    for day, path in days.items():
        result = repair_day(path, depth=args.depth, keep_backup=args.backup)
        if result is None:
            continue
        if result:
            repaired.append(day)
            _log(f"  {day} repaired and verified")
        else:
            failed.append(day)
            _log(f"  {day} FAILED verification")
    _log(f"\nRepaired {len(repaired)} day(s){f', FAILED: {failed}' if failed else ''}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
