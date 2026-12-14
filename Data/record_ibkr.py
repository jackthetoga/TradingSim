# record_ibkr.py
# pip install ib_async pyarrow

"""
Record live Level 2 (market depth) and Time & Sales from Interactive Brokers into the
parquet layout the Simulator already replays.

The Simulator's read path is purely file/schema driven (see Simulator._load_booktape and
Simulator/DataCatalog.scan_catalog), so nothing here touches the Simulator itself. We just
produce the same schemas as Data/download_day_databento.py. Default feed names:

    IBKR.SMARTDEPTH.<DAY>.mbp-10.parquet   ts_event, symbol, {bid,ask}_{px,sz}_00..09
    IBKR.ALLLAST.<DAY>.trades.parquet      ts_event, symbol, price, size (+ exchange, ts_recv)
    IBKR.TRADES.<DAY>.ohlcv-1s.parquet     ts_event, symbol, open, high, low, close, volume
    IBKR.TRADES.<DAY>.ohlcv-{10s,1m,5m}.parquet   (built from the 1s file)

Two IBKR quirks drive the design, and both are worth understanding before trusting the output:

1. Depth updates carry no timestamp at all. The callback is
   updateMktDepthL2(tickerId, position, marketMaker, operation, side, price, size, isSmartDepth)
   -- there is no time field. Trades from reqTickByTickData do carry a timestamp, but only to
   whole-second resolution. So the two streams have no shared exchange clock.

   Since the Simulator's fill engine sweeps orders against the book and fills passive limits off
   tape prints, book/tape *ordering* matters far more than absolute accuracy: a trade sequenced
   before the book update it caused produces fills that could not have happened. We therefore
   stamp both streams off one local receipt clock, then apply a single constant offset (estimated
   from the observed local-vs-exchange lag) to the whole session. A constant shift cannot reorder
   anything, so causality is preserved exactly while absolute accuracy improves.

   Trades are additionally clamped into their true exchange second, which keeps 1s bar boundaries
   exact and keeps the chart consistent with the tape. See resolve_timestamps().

2. Depth arrives as incremental insert/update/delete operations against row positions, and on
   MPID-level feeds several rows can share one price. ib_async maintains the row list for us; we
   aggregate rows by price into the top 10 price levels that the Simulator expects.

Because this is a long-running live process, rows are spooled to crash-resilient Arrow IPC stream
files as they arrive and only converted to parquet at the end. If the process dies mid-session,
rerun with --finalize-only to rebuild the parquet from whatever was spooled.

Symbols do not have to be known up front. The session is interactive: type tickers at the console
as they show up on your scanner, or point --watch-file at a file your scanner writes. Depth
subscriptions are the scarce resource (three on the default market data allowance), so dropping a
symbol frees a slot while keeping everything captured so far -- re-adding it later appends to the
same capture rather than starting over.

Examples
--------
    # Check connectivity and entitlements before trusting a session -- records nothing
    python Data/record_ibkr.py --probe AAPL

    # Interactive: start empty, add symbols at the console as the scanner surfaces them
    python Data/record_ibkr.py --end 10:30
    > ABCD                 # bare tickers are an implicit 'add'
    > drop ABCD            # frees a depth slot, keeps the capture
    > list

    # Scanner-driven: the scanner appends tickers to a file, the recorder picks them up
    python Data/record_ibkr.py --watch-file /tmp/watchlist.txt --start 07:00 --end 10:30

    # Recover parquet after a crash / disconnect (symbols are discovered from the spool)
    python Data/record_ibkr.py --day 2026-07-24 --finalize-only

    # Exercise the whole write path with synthetic data, no TWS connection needed
    python Data/record_ibkr.py --selftest --out-dir /tmp/ibkr_selftest
"""

from __future__ import annotations

import argparse
import asyncio
import math
import random
import shutil
import signal
import statistics
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import datapaths  # noqa: E402  (repo-root module: where data lives, outside the checkout)
import market_files as market  # noqa: E402
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR_DEFAULT = datapaths.DATABENTO_OUT
SPOOL_DIRNAME = ".ibkr_spool"

BOOK_DEPTH = 10
NS_PER_SEC = 1_000_000_000

UTC = ZoneInfo("UTC")
ET = ZoneInfo("America/New_York")

BID_PX_COLS = [f"bid_px_{i:02d}" for i in range(BOOK_DEPTH)]
BID_SZ_COLS = [f"bid_sz_{i:02d}" for i in range(BOOK_DEPTH)]
ASK_PX_COLS = [f"ask_px_{i:02d}" for i in range(BOOK_DEPTH)]
ASK_SZ_COLS = [f"ask_sz_{i:02d}" for i in range(BOOK_DEPTH)]

# Matches the Databento mbp-10 output exactly: prices are null and sizes are 0 for empty levels.
MBP10_SCHEMA = pa.schema(
    [("ts_event", pa.timestamp("ns", tz="UTC")), ("symbol", pa.string())]
    + [(c, pa.float64()) for c in BID_PX_COLS]
    + [(c, pa.uint32()) for c in BID_SZ_COLS]
    + [(c, pa.float64()) for c in ASK_PX_COLS]
    + [(c, pa.uint32()) for c in ASK_SZ_COLS]
)

TRADES_SCHEMA = pa.schema(
    [
        ("ts_event", pa.timestamp("ns", tz="UTC")),
        ("symbol", pa.string()),
        ("price", pa.float64()),
        ("size", pa.uint32()),
        ("exchange", pa.string()),
        ("ts_recv", pa.timestamp("ns", tz="UTC")),
    ]
)

OHLCV_1S_SCHEMA = pa.schema(
    [
        ("ts_event", pa.timestamp("ns", tz="UTC")),
        ("symbol", pa.string()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.uint64()),
    ]
)

# Columns the Simulator actually reads; a merge must never drop these.
MBP10_REQUIRED = ["ts_event", "symbol"] + BID_PX_COLS + BID_SZ_COLS + ASK_PX_COLS + ASK_SZ_COLS
TRADES_REQUIRED = ["ts_event", "symbol", "price", "size"]
OHLCV_REQUIRED = ["ts_event", "symbol", "open", "high", "low", "close", "volume"]

# Spool schemas keep the raw local clock so the offset can be estimated over the full session
# and applied once at finalize time. Symbol is implied by the filename.
MBP10_SPOOL_SCHEMA = pa.schema(
    [("ts_local_ns", pa.int64())]
    + [(c, pa.float64()) for c in BID_PX_COLS]
    + [(c, pa.uint32()) for c in BID_SZ_COLS]
    + [(c, pa.float64()) for c in ASK_PX_COLS]
    + [(c, pa.uint32()) for c in ASK_SZ_COLS]
)

TRADES_SPOOL_SCHEMA = pa.schema(
    [
        ("ts_local_ns", pa.int64()),
        ("ts_exch_ns", pa.int64()),
        ("price", pa.float64()),
        ("size", pa.uint32()),
        ("exchange", pa.string()),
    ]
)


def _log(msg: str) -> None:
    print(f"[{datetime.now(ET).strftime('%H:%M:%S')}] {msg}", flush=True)


def _connect_kwargs() -> Dict[str, Any]:
    """
    Connect strictly as a data reader.

    ib_async's default connect fetches open orders and completed orders, which TWS classifies as
    requests needing API write access. With Read-Only API enabled those requests are refused --
    TWS warns about write access and the calls sit there until they time out, adding ~5s to every
    connect. A recorder has no business asking about orders, so we suppress all of it.
    """
    kwargs: Dict[str, Any] = {"readonly": True}
    try:
        from ib_async.ib import StartupFetch

        kwargs["fetchFields"] = StartupFetch(0)
    except (ImportError, ValueError):
        pass
    return kwargs


_CONNECT_READONLY = _connect_kwargs()


def parse_entitlements(msg: str) -> Tuple[Dict[str, List[str]], Dict[str, List[str]]]:
    """
    Decode IB error 2152 into (entitled, missing) maps of {"Top"|"Depth": [exchanges]}.

    2152 is the only trustworthy statement of what market data this login can actually see. It
    arrives unprompted a second or two after the first data request and reads like:

        Exchanges - Top: IBEOS; OVERNIGHT; Need additional market data permissions -
        Depth: BATS; NASDAQ; ARCA; Top: BYX; PEARL;

    Everything before the "Need additional..." marker is entitled, everything after is not.
    """
    marker = "Need additional market data permissions"
    have_text, _, missing_text = msg.partition(marker)

    def groups(text: str) -> Dict[str, List[str]]:
        out: Dict[str, List[str]] = {}
        label: Optional[str] = None
        for chunk in text.split(";"):
            chunk = chunk.strip()
            for key in ("Depth:", "Top:"):
                if key in chunk:
                    label = key.rstrip(":")
                    chunk = chunk.split(key, 1)[1].strip()
                    out.setdefault(label, [])
                    break
            chunk = chunk.lstrip("- ").strip()
            if label and chunk:
                out.setdefault(label, []).append(chunk)
        return out

    return groups(have_text), groups(missing_text)


# ----------------------------------------------------------------------------------------------
# Book aggregation
# ----------------------------------------------------------------------------------------------


def aggregate_levels(
    rows: Iterable[Any], *, descending: bool, depth: int = BOOK_DEPTH
) -> List[Tuple[float, int]]:
    """
    Collapse IBKR depth rows into the top `depth` price levels.

    IBKR returns one row per market maker (MPID feeds) or per exchange (smart depth), so several
    rows routinely share a price. The Simulator expects price-aggregated levels, so we sum sizes
    per price and keep the best `depth` prices.

    Prices are rounded to 6dp before use as a dict key: IBKR floats arrive with binary
    representation noise (3.6300000000000003) that would otherwise split one level into two.
    """
    acc: Dict[float, int] = {}
    for row in rows:
        price = getattr(row, "price", None)
        if price is None:
            continue
        try:
            price = float(price)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(price) or price <= 0.0:
            continue
        try:
            size = int(float(getattr(row, "size", 0) or 0))
        except (TypeError, ValueError):
            continue
        if size <= 0:
            continue
        key = round(price, 6)
        acc[key] = acc.get(key, 0) + size

    prices = sorted(acc.keys(), reverse=descending)[:depth]
    return [(p, acc[p]) for p in prices]


def _pad_levels(
    levels: Sequence[Tuple[float, int]], depth: int = BOOK_DEPTH
) -> Tuple[List[Optional[float]], List[int]]:
    px: List[Optional[float]] = [None] * depth
    sz: List[int] = [0] * depth
    for i, (p, s) in enumerate(levels[:depth]):
        px[i] = p
        sz[i] = s
    return px, sz


# ----------------------------------------------------------------------------------------------
# Crash-resilient spool
# ----------------------------------------------------------------------------------------------


class SpoolWriter:
    """
    Append-only Arrow IPC stream writer with buffered row batches.

    The IPC stream format is used instead of parquet because a truncated stream is still readable
    up to the last complete batch, whereas a parquet file without its footer is unrecoverable.
    """

    def __init__(self, path: Path, schema: pa.Schema, *, flush_rows: int = 4096):
        self.path = path
        self.schema = schema
        self.flush_rows = max(1, flush_rows)
        self._cols: List[List[Any]] = [[] for _ in schema]
        self._n = 0
        self.rows_written = 0
        path.parent.mkdir(parents=True, exist_ok=True)
        self._sink = pa.OSFile(str(path), "wb")
        self._writer = pa.ipc.new_stream(self._sink, schema)

    def append(self, values: Sequence[Any]) -> None:
        for col, v in zip(self._cols, values):
            col.append(v)
        self._n += 1
        if self._n >= self.flush_rows:
            self.flush()

    def flush(self) -> None:
        if self._n == 0:
            return
        arrays = [pa.array(col, type=f.type) for col, f in zip(self._cols, self.schema)]
        self._writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=self.schema))
        self.rows_written += self._n
        for col in self._cols:
            col.clear()
        self._n = 0

    def close(self) -> None:
        try:
            self.flush()
        finally:
            try:
                self._writer.close()
            finally:
                self._sink.close()


def read_spool(path: Path, schema: pa.Schema) -> pa.Table:
    """Read a spool file, tolerating a truncated tail from an unclean shutdown."""
    if not path.exists():
        return schema.empty_table()
    batches: List[pa.RecordBatch] = []
    try:
        with pa.OSFile(str(path), "rb") as src:
            reader = pa.ipc.open_stream(src)
            while True:
                try:
                    batches.append(reader.read_next_batch())
                except StopIteration:
                    break
    except pa.ArrowInvalid as exc:
        _log(f"  warning: {path.name} truncated ({exc}); recovered {len(batches)} batch(es)")
    except OSError as exc:
        _log(f"  warning: {path.name} truncated; recovered {len(batches)} batch(es) ({exc})")
    if not batches:
        return schema.empty_table()
    return pa.Table.from_batches(batches, schema=schema.with_metadata(reader.schema.metadata))


def _spool_source(tables: Sequence[pa.Table], legacy_source: Optional[str] = None) -> str:
    """A restart or --finalize-only must not change the recorded subscription."""
    sources = {
        (t.schema.metadata or {}).get(b"market_source", b"").decode() or legacy_source
        for t in tables
    }
    if None in sources:
        raise ValueError(
            "Unlabelled IBKR spool. For --finalize-only specify the original --tick-type "
            "and --smart-depth or --no-smart-depth."
        )
    if len(sources) != 1:
        raise ValueError(f"Conflicting IBKR spool sources: {sources}")
    return sources.pop()


def read_spools(paths: Sequence[Path], schema: pa.Schema, legacy_source: Optional[str] = None) -> pa.Table:
    """
    Concatenate every spool segment for one symbol.

    A symbol accumulates one segment per subscription: dropping and re-adding it, or restarting
    the recorder mid-session, starts a new segment rather than truncating the earlier one. Arrow
    IPC streams each carry their own header, so segments cannot simply be appended to one file.
    """
    tables = [read_spool(p, schema) for p in paths]
    tables = [t for t in tables if t.num_rows]
    if not tables:
        return schema.empty_table()
    source = _spool_source(tables, legacy_source)
    return pa.concat_tables(tables).replace_schema_metadata({"market_source": source})


def spool_paths(spool_dir: Path, symbol: str, kind: str) -> List[Path]:
    return sorted((spool_dir / symbol).glob(f"{kind}.*.arrow"))


def discover_spooled_symbols(spool_dir: Path) -> List[str]:
    """List symbols with spooled data, so --finalize-only need not be told what was recorded."""
    if not spool_dir.exists():
        return []
    return sorted(
        p.name for p in spool_dir.iterdir() if p.is_dir() and any(p.glob("*.arrow"))
    )


# ----------------------------------------------------------------------------------------------
# Per-symbol recording state
# ----------------------------------------------------------------------------------------------


def _new_run_id() -> str:
    return datetime.now(ET).strftime("%H%M%S")


def _subscription_sources(smart_depth: bool, tick_type: str) -> Tuple[str, str]:
    return ("IBKR.SMARTDEPTH" if smart_depth else "IBKR.DEPTH", f"IBKR.{tick_type.upper()}")


@dataclass
class SymbolRecorder:
    symbol: str
    spool_dir: Path
    run_id: str = field(default_factory=_new_run_id)
    snapshot_interval_ns: int = 0
    depth: int = BOOK_DEPTH
    smart_depth: bool = True
    tick_type: str = "AllLast"

    _mbp_spool: SpoolWriter = field(init=False)
    _trd_spool: SpoolWriter = field(init=False)
    _last_snapshot: Optional[Tuple[Any, ...]] = field(default=None, init=False)
    _last_emit_ns: int = field(default=0, init=False)
    _dirty: Optional[Tuple[Any, ...]] = field(default=None, init=False)
    book_rows: int = field(default=0, init=False)
    trade_rows: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        seg = self.spool_dir / self.symbol
        book, tape = _subscription_sources(self.smart_depth, self.tick_type)
        self._mbp_spool = SpoolWriter(
            seg / f"mbp10.{self.run_id}.arrow", MBP10_SPOOL_SCHEMA.with_metadata({"market_source": book})
        )
        self._trd_spool = SpoolWriter(
            seg / f"trades.{self.run_id}.arrow", TRADES_SPOOL_SCHEMA.with_metadata({"market_source": tape})
        )

    def on_book(self, ts_local_ns: int, bids: Sequence[Any], asks: Sequence[Any]) -> None:
        """Aggregate the current depth rows and spool a snapshot if the top of book changed."""
        bid_levels = aggregate_levels(bids, descending=True, depth=self.depth)
        ask_levels = aggregate_levels(asks, descending=False, depth=self.depth)
        bid_px, bid_sz = _pad_levels(bid_levels, self.depth)
        ask_px, ask_sz = _pad_levels(ask_levels, self.depth)
        snapshot = tuple(bid_px + bid_sz + ask_px + ask_sz)

        if snapshot == self._last_snapshot:
            return
        self._last_snapshot = snapshot

        if self.snapshot_interval_ns and (ts_local_ns - self._last_emit_ns) < self.snapshot_interval_ns:
            self._dirty = snapshot
            return
        self._emit(ts_local_ns, snapshot)

    def flush_dirty(self, ts_local_ns: int) -> None:
        """Emit a snapshot that was suppressed by the throttle, so the book never goes stale."""
        if self._dirty is None:
            return
        if (ts_local_ns - self._last_emit_ns) < self.snapshot_interval_ns:
            return
        self._emit(ts_local_ns, self._dirty)

    def _emit(self, ts_local_ns: int, snapshot: Tuple[Any, ...]) -> None:
        self._mbp_spool.append((ts_local_ns,) + snapshot)
        self._last_emit_ns = ts_local_ns
        self._dirty = None
        self.book_rows += 1

    def on_trade(
        self, ts_local_ns: int, ts_exch_ns: int, price: float, size: int, exchange: str
    ) -> None:
        if size <= 0 or not math.isfinite(price) or price <= 0.0:
            return
        self._trd_spool.append((ts_local_ns, ts_exch_ns, float(price), int(size), exchange or ""))
        self.trade_rows += 1

    def flush(self) -> None:
        """
        Push buffered rows into the spool.

        Called on a timer during recording rather than only when the row buffer fills: a quiet
        symbol could otherwise hold rows in memory for minutes, and an unclean shutdown can only
        recover batches that actually reached disk.
        """
        self._mbp_spool.flush()
        self._trd_spool.flush()

    def close(self) -> None:
        self._mbp_spool.close()
        self._trd_spool.close()


# ----------------------------------------------------------------------------------------------
# Timestamp reconciliation
# ----------------------------------------------------------------------------------------------


def estimate_clock_offset_ns(ts_local_ns: Sequence[int], ts_exch_ns: Sequence[int]) -> int:
    """
    Estimate how far our local receipt clock runs behind true exchange event time.

    A trade reported with exchange second S actually happened somewhere in [S, S+1), so on average
    at S + 0.5s. The median of (local_receipt - S) across the session therefore overstates true
    latency by about half a second, which we subtract back out. The median (rather than the mean)
    keeps a handful of GC pauses or network stalls from dragging the estimate.
    """
    deltas = [int(l) - int(e) for l, e in zip(ts_local_ns, ts_exch_ns) if e > 0]
    if not deltas:
        return 0
    offset = int(statistics.median(deltas)) - NS_PER_SEC // 2
    return max(0, offset)


def resolve_timestamps(
    ts_local_ns: Sequence[int],
    ts_exch_ns: Optional[Sequence[int]],
    offset_ns: int,
    mode: str,
) -> List[int]:
    """
    Map raw local receipt times onto the session's event clock.

    mode="clamped" (default, trades only): shift by the constant offset, then clamp into the
      reported exchange second. Clamping keeps 1s bar boundaries exactly right, so the chart and
      the tape always agree, and it only bites when the offset estimate was already off by >0.5s.
    mode="local": shift by the constant offset only. Used for depth, which has no exchange
      timestamp to clamp against. A constant shift preserves ordering exactly.
    mode="exchange": trust the raw exchange second and discard sub-second detail entirely.
    """
    if mode == "exchange" and ts_exch_ns is not None:
        return [int(e) for e in ts_exch_ns]

    shifted = [int(l) - offset_ns for l in ts_local_ns]
    if mode != "clamped" or ts_exch_ns is None:
        return shifted

    out: List[int] = []
    for est, sec in zip(shifted, ts_exch_ns):
        sec = int(sec)
        if sec <= 0:
            out.append(est)
            continue
        out.append(min(max(est, sec), sec + NS_PER_SEC - 1))
    return out


# ----------------------------------------------------------------------------------------------
# Parquet assembly
# ----------------------------------------------------------------------------------------------


def _sorted_by_ts(table: pa.Table) -> pa.Table:
    """
    Sort by ts_event, breaking ties on arrival order.

    Arrow's sort is not guaranteed stable across versions, and the tape's within-second ordering is
    exactly the information we cannot afford to scramble, so ties are broken explicitly.
    """
    if table.num_rows == 0:
        return table
    seq = pa.array(range(table.num_rows), type=pa.int64())
    tmp = table.append_column("_seq", seq)
    idx = pc.sort_indices(tmp, sort_keys=[("ts_event", "ascending"), ("_seq", "ascending")])
    return pc.take(tmp, idx).drop_columns(["_seq"])


def build_mbp10_table(symbol: str, spool: pa.Table, offset_ns: int) -> pa.Table:
    n = spool.num_rows
    if n == 0:
        return MBP10_SCHEMA.empty_table()
    ts = resolve_timestamps(spool["ts_local_ns"].to_pylist(), None, offset_ns, "local")
    cols: Dict[str, pa.Array] = {
        "ts_event": pa.array(ts, type=pa.int64()).cast(pa.timestamp("ns", tz="UTC")),
        "symbol": pa.array([symbol] * n, type=pa.string()),
    }
    for name in BID_PX_COLS + BID_SZ_COLS + ASK_PX_COLS + ASK_SZ_COLS:
        cols[name] = spool[name].combine_chunks()
    return _sorted_by_ts(pa.table(cols, schema=MBP10_SCHEMA))


def build_trades_table(symbol: str, spool: pa.Table, offset_ns: int, clock_mode: str) -> pa.Table:
    n = spool.num_rows
    if n == 0:
        return TRADES_SCHEMA.empty_table()
    local = spool["ts_local_ns"].to_pylist()
    exch = spool["ts_exch_ns"].to_pylist()
    ts = resolve_timestamps(local, exch, offset_ns, clock_mode)
    table = pa.table(
        {
            "ts_event": pa.array(ts, type=pa.int64()).cast(pa.timestamp("ns", tz="UTC")),
            "symbol": pa.array([symbol] * n, type=pa.string()),
            "price": spool["price"].combine_chunks(),
            "size": spool["size"].combine_chunks(),
            "exchange": spool["exchange"].combine_chunks(),
            "ts_recv": pa.array(local, type=pa.int64()).cast(pa.timestamp("ns", tz="UTC")),
        },
        schema=TRADES_SCHEMA,
    )
    return _sorted_by_ts(table)


def build_ohlcv_1s(trades: pa.Table) -> pa.Table:
    """Bucket trades into 1-second OHLCV bars. Input must already be sorted by ts_event."""
    if trades.num_rows == 0:
        return OHLCV_1S_SCHEMA.empty_table()

    ts = pc.cast(trades["ts_event"], pa.int64()).to_pylist()
    px = trades["price"].to_pylist()
    sz = trades["size"].to_pylist()
    symbols = trades["symbol"].to_pylist()

    out_ts: List[int] = []
    out_sym: List[str] = []
    out_o: List[float] = []
    out_h: List[float] = []
    out_l: List[float] = []
    out_c: List[float] = []
    out_v: List[int] = []

    cur_bucket = -1
    for t, p, s, sym in zip(ts, px, sz, symbols):
        bucket = (int(t) // NS_PER_SEC) * NS_PER_SEC
        if bucket != cur_bucket:
            cur_bucket = bucket
            out_ts.append(bucket)
            out_sym.append(sym)
            out_o.append(p)
            out_h.append(p)
            out_l.append(p)
            out_c.append(p)
            out_v.append(int(s))
            continue
        if p > out_h[-1]:
            out_h[-1] = p
        if p < out_l[-1]:
            out_l[-1] = p
        out_c[-1] = p
        out_v[-1] += int(s)

    return pa.table(
        {
            "ts_event": pa.array(out_ts, type=pa.int64()).cast(pa.timestamp("ns", tz="UTC")),
            "symbol": pa.array(out_sym, type=pa.string()),
            "open": pa.array(out_o, type=pa.float64()),
            "high": pa.array(out_h, type=pa.float64()),
            "low": pa.array(out_l, type=pa.float64()),
            "close": pa.array(out_c, type=pa.float64()),
            "volume": pa.array(out_v, type=pa.uint64()),
        },
        schema=OHLCV_1S_SCHEMA,
    )


def _align_to_union(table: pa.Table, schema: pa.Schema) -> pa.Table:
    """Project a table onto a superset schema, filling absent columns with nulls."""
    arrays = []
    for fld in schema:
        if fld.name in table.column_names:
            arrays.append(table[fld.name].combine_chunks().cast(fld.type))
        else:
            arrays.append(pa.nulls(table.num_rows, type=fld.type))
    return pa.Table.from_arrays(arrays, schema=schema)


def merge_into_day_file(
    path: Path, new_table: pa.Table, symbols: Sequence[str], required: Sequence[str]
) -> None:
    """
    Write `new_table` into a shared per-day file, replacing any rows for `symbols`.

    Day files hold every symbol for that session, so recording a second symbol -- or re-recording
    one after a crash -- has to merge rather than overwrite.

    The two sides can disagree on columns: a Databento file carries instrument_id, sequence and
    friends that we cannot populate, while we carry an `exchange` column it lacks. We merge on the
    union and null-fill both sides, so a recording dropped next to existing Databento data never
    costs that data any of its columns.
    """
    if new_table.num_rows == 0:
        return

    combined = new_table
    if path.exists():
        existing = pq.read_table(path)
        missing = [c for c in required if c not in existing.column_names]
        if missing:
            raise ValueError(
                f"Cannot merge into {path.name}: existing file lacks required column(s) {missing}. "
                f"Move it aside or record into a different --out-dir."
            )

        keep = pc.invert(pc.is_in(existing["symbol"], value_set=pa.array(list(symbols), pa.string())))
        existing = existing.filter(keep)

        fields = list(existing.schema)
        extra = [f for f in new_table.schema if f.name not in existing.column_names]
        union = pa.schema(fields + extra)
        if extra:
            _log(f"  {path.name}: adding column(s) {[f.name for f in extra]} (null for existing rows)")
        combined = pa.concat_tables(
            [_align_to_union(existing, union), _align_to_union(new_table, union)]
        )

    combined = _sorted_by_ts(combined)
    tmp = path.with_suffix(path.suffix + ".tmp")
    pq.write_table(combined, tmp)
    tmp.replace(path)
    _log(f"  wrote {path.name}  ({combined.num_rows:,} rows)")


def _build_higher_timeframes(src: Path, destinations: Sequence[Path]) -> None:
    """Derive 10s/1m/5m bars using the same builder the Databento downloader uses."""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    try:
        from download_day_databento import build_bars_from_ohlcv_1s
    except ImportError as exc:
        _log(f"  skipping 10s/1m/5m bars: {exc}")
        return

    if not src.exists():
        return
    for dst, freq in zip(destinations, ("10s", "1min", "5min")):
        try:
            build_bars_from_ohlcv_1s(src, dst, freq=freq)
            _log(f"  wrote {dst.name}")
        except Exception as exc:  # noqa: BLE001 - a bad bar build must not lose the raw capture
            _log(f"  failed to build {freq} bars: {exc}")


def _output_paths(out_dir: Path, day: str, book_source: str, tape_source: str) -> Tuple[Path, Path, List[Path]]:
    """Check all products before capture and again before replacing any day file."""
    book = market.resolve(out_dir, day, market.BOOK, source=book_source)
    tape = market.resolve(out_dir, day, market.TAPE, source=tape_source)
    seconds = market.resolve(out_dir, day, "ohlcv-1s", source="IBKR.TRADES")
    # A legacy 1s file may also contain rows recorded by another provider.
    rollup_source = market.parse(seconds).source or "DERIVED.BARS"
    rollups = [market.resolve(out_dir, day, kind, source=rollup_source) for kind in market.BARS[1:]]
    return book, tape, [seconds, *rollups]


def finalize(
    out_dir: Path, day: str, symbols: Sequence[str] = (), *, clock_mode: str = "clamped",
    smart_depth: Optional[bool] = None, tick_type: Optional[str] = None,
) -> None:
    """
    Convert spooled Arrow streams into the Simulator's parquet layout.

    With no `symbols`, everything found in the spool is finalized. That is what you want after
    an interactive session, where the symbol list was decided at runtime rather than on the
    command line.
    """
    spool_dir = out_dir / SPOOL_DIRNAME / day
    if not spool_dir.exists():
        _log(f"No spool directory at {spool_dir}; nothing to finalize.")
        return

    symbols = list(symbols) or discover_spooled_symbols(spool_dir)
    if not symbols:
        _log(f"No spooled symbols under {spool_dir}; nothing to finalize.")
        return

    _log(f"Finalizing {day} -> {out_dir}")

    legacy_book = None if smart_depth is None else ("IBKR.SMARTDEPTH" if smart_depth else "IBKR.DEPTH")
    legacy_tape = f"IBKR.{tick_type.upper()}" if tick_type else None
    mbp_spools = {
        s: read_spools(spool_paths(spool_dir, s, "mbp10"), MBP10_SPOOL_SCHEMA, legacy_book) for s in symbols
    }
    trd_spools = {
        s: read_spools(spool_paths(spool_dir, s, "trades"), TRADES_SPOOL_SCHEMA, legacy_tape) for s in symbols
    }

    # One offset for the whole session, across all symbols: it models the feed's transport latency,
    # which is a property of the connection rather than of any single instrument.
    all_local: List[int] = []
    all_exch: List[int] = []
    for tbl in trd_spools.values():
        if tbl.num_rows:
            all_local.extend(tbl["ts_local_ns"].to_pylist())
            all_exch.extend(tbl["ts_exch_ns"].to_pylist())
    offset_ns = estimate_clock_offset_ns(all_local, all_exch)
    _log(f"  estimated feed latency: {offset_ns / 1e6:.1f} ms (from {len(all_local):,} trades)")
    if offset_ns > NS_PER_SEC:
        _log(
            "  warning: that is over a second. Expect a laggy feed, a machine clock that is not "
            "NTP-synced, or a saturated event loop. Timestamps may be materially off."
        )

    mbp_tables: List[pa.Table] = []
    trd_tables: List[pa.Table] = []
    ohlcv_tables: List[pa.Table] = []
    recorded: List[str] = []

    for sym in symbols:
        mbp = build_mbp10_table(sym, mbp_spools[sym], offset_ns)
        trd = build_trades_table(sym, trd_spools[sym], offset_ns, clock_mode)
        if mbp.num_rows == 0 and trd.num_rows == 0:
            _log(f"  {sym}: no data captured, skipping")
            continue
        if mbp.num_rows == 0 or trd.num_rows == 0:
            # The Simulator requires both files to load a session, so half a capture is not
            # something to write out silently as if it were usable.
            side = "book snapshots" if mbp.num_rows == 0 else "trades"
            _log(f"  {sym}: SKIPPING -- captured no {side}, so the session would not load.")
            _log(f"          Check the spool in {spool_dir} before discarding it.")
            continue
        recorded.append(sym)
        mbp_tables.append(mbp)
        trd_tables.append(trd)
        ohlcv_tables.append(build_ohlcv_1s(trd))
        _log(f"  {sym}: {mbp.num_rows:,} book snapshots, {trd.num_rows:,} trades")

    if not recorded:
        _log("Nothing captured; no parquet written.")
        return

    # Resolve the entire set first: a conflict in the last product must not change the first.
    book_source = _spool_source([mbp_spools[s] for s in recorded])
    tape_source = _spool_source([trd_spools[s] for s in recorded])
    book, tape, bars = _output_paths(out_dir, day, book_source, tape_source)
    out_dir.mkdir(parents=True, exist_ok=True)
    merge_into_day_file(
        book,
        pa.concat_tables(mbp_tables),
        recorded,
        MBP10_REQUIRED,
    )
    merge_into_day_file(
        tape,
        pa.concat_tables(trd_tables),
        recorded,
        TRADES_REQUIRED,
    )
    merge_into_day_file(
        bars[0],
        pa.concat_tables(ohlcv_tables),
        recorded,
        OHLCV_REQUIRED,
    )
    _build_higher_timeframes(bars[0], bars[1:])
    _log(f"Done. Load in the Simulator as: {', '.join(f'{s} {day}' for s in recorded)}")


# ----------------------------------------------------------------------------------------------
# Live capture
# ----------------------------------------------------------------------------------------------


CONSOLE_HELP = """
  add SYM [SYM...]   start recording a symbol (bare tickers work too: just type "ABCD")
  drop SYM [SYM...]  stop recording, freeing a depth subscription (spooled data is kept)
  list               show what is recording and the current row counts
  flush              force buffered rows out to the spool
  quit               stop recording and write the parquet files
"""


def parse_watchlist(path: Path) -> List[str]:
    """Read symbols from a watchlist file, ignoring blanks and # comments."""
    out: List[str] = []
    for raw in path.read_text().splitlines():
        line = raw.split("#", 1)[0]
        for tok in line.replace(",", " ").split():
            sym = tok.strip().upper()
            if sym and sym not in out:
                out.append(sym)
    return out


async def _stdin_reader() -> Optional[asyncio.StreamReader]:
    """Wrap stdin as an asyncio stream, or return None when there is no usable stdin."""
    try:
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader()
        await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
        return reader
    except (OSError, ValueError):
        return None


class IBKRSession:
    """
    A recording session whose symbol set can change while it runs.

    Subscriptions and recorders have deliberately separate lifetimes. Dropping a symbol cancels its
    IBKR subscriptions -- which is the point, since depth subscriptions are the scarce resource --
    but keeps its recorder and spool, so re-adding it later appends to the same capture instead of
    starting over. Every symbol touched during the session is finalized at the end, whether or not
    it was still subscribed.
    """

    # IBKR rejects a second tick-by-tick request for the same instrument inside 15 seconds.
    TICK_RESUB_COOLDOWN_S = 15.0

    def __init__(self, args: argparse.Namespace, day: str, spool_dir: Path):
        self.args = args
        self.day = day
        self.spool_dir = spool_dir
        self.run_id = _new_run_id()
        self.recorders: Dict[str, SymbolRecorder] = {}
        self.active: Dict[str, Any] = {}
        self._by_conid: Dict[int, SymbolRecorder] = {}
        self._last_tick_sub: Dict[str, float] = {}
        self._interval_ns = int(args.snapshot_ms * 1_000_000)
        self._watch_mtime = 0.0
        self._stop = asyncio.Event()
        self._ib: Any = None

    # -- subscription management ----------------------------------------------------------------

    @property
    def cap(self) -> int:
        return self.args.max_depth_subs

    async def subscribe(self, symbol: str) -> bool:
        symbol = symbol.strip().upper()
        if not symbol:
            return False
        if symbol in self.active:
            _log(f"  {symbol} is already recording")
            return False
        if len(self.active) >= self.cap:
            _log(
                f"  cannot add {symbol}: {len(self.active)}/{self.cap} depth subscriptions in use. "
                f"Drop one first ('drop SYM')."
            )
            return False

        from ib_async import Stock

        qualified = [
            c
            for c in await self._ib.qualifyContractsAsync(Stock(symbol, "SMART", "USD"))
            if getattr(c, "conId", 0)
        ]
        if not qualified:
            _log(f"  {symbol}: could not qualify contract, skipping")
            return False
        contract = qualified[0]

        elapsed = time.monotonic() - self._last_tick_sub.get(symbol, -1e9)
        if elapsed < self.TICK_RESUB_COOLDOWN_S:
            wait = self.TICK_RESUB_COOLDOWN_S - elapsed
            _log(f"  {symbol}: waiting {wait:.0f}s for IBKR's tick-by-tick re-request cooldown")
            await asyncio.sleep(wait)

        rec = self.recorders.get(symbol)
        if rec is None:
            rec = SymbolRecorder(
                symbol, self.spool_dir, self.run_id, snapshot_interval_ns=self._interval_ns,
                smart_depth=self.args.smart_depth, tick_type=self.args.tick_type,
            )
            self.recorders[symbol] = rec
        self._by_conid[contract.conId] = rec

        self._ib.reqMktDepth(
            contract, numRows=self.args.depth_rows, isSmartDepth=self.args.smart_depth
        )
        self._ib.reqTickByTickData(contract, self.args.tick_type, 0, False)
        self._last_tick_sub[symbol] = time.monotonic()
        self.active[symbol] = contract
        _log(f"+ {symbol} recording  ({len(self.active)}/{self.cap} depth subs)")
        return True

    def unsubscribe(self, symbol: str) -> bool:
        symbol = symbol.strip().upper()
        contract = self.active.pop(symbol, None)
        if contract is None:
            _log(f"  {symbol} is not recording")
            return False
        try:
            self._ib.cancelMktDepth(contract, isSmartDepth=self.args.smart_depth)
            self._ib.cancelTickByTickData(contract, self.args.tick_type)
        except Exception as exc:  # noqa: BLE001 - a failed cancel must not stop other symbols
            _log(f"  {symbol}: cancel failed ({exc})")
        rec = self.recorders.get(symbol)
        if rec is not None:
            rec.flush()
        _log(f"- {symbol} stopped, capture kept  ({len(self.active)}/{self.cap} depth subs)")
        return True

    def status(self) -> str:
        if not self.recorders:
            return "  nothing recorded yet"
        lines = []
        for sym, rec in sorted(self.recorders.items()):
            state = "recording" if sym in self.active else "stopped"
            lines.append(f"  {sym:<8} {state:<10} {rec.book_rows:>9,} snapshots  {rec.trade_rows:>8,} trades")
        lines.append(f"  {len(self.active)}/{self.cap} depth subscriptions in use")
        return "\n".join(lines)

    # -- control surfaces ----------------------------------------------------------------------

    async def _console(self) -> None:
        reader = await _stdin_reader()
        if reader is None:
            _log("stdin unavailable; console disabled (use --watch-file to add symbols).")
            return
        _log("Console ready -- type 'help' for commands.")
        while not self._stop.is_set():
            line = await reader.readline()
            if not line:
                return  # EOF: running detached, so just stop reading
            await self._dispatch(line.decode(errors="replace").strip())

    async def _dispatch(self, line: str) -> None:
        if not line:
            return
        parts = line.replace(",", " ").split()
        cmd, rest = parts[0].lower(), parts[1:]

        if cmd in ("help", "?", "h"):
            print(CONSOLE_HELP)
        elif cmd in ("add", "a", "+"):
            for sym in rest:
                await self.subscribe(sym)
        elif cmd in ("drop", "d", "-", "rm", "remove"):
            for sym in rest:
                self.unsubscribe(sym)
        elif cmd in ("list", "ls", "status", "st"):
            print(self.status())
        elif cmd == "flush":
            for rec in self.recorders.values():
                rec.flush()
            _log("  spools flushed")
        elif cmd in ("quit", "exit", "stop", "q"):
            _log("Stopping on request...")
            self.stop()
        elif all(s.replace(".", "").isalnum() for s in parts):
            # Bare tickers are the overwhelmingly common input, so treat them as an implicit add.
            for sym in parts:
                await self.subscribe(sym)
        else:
            _log(f"  unknown command {cmd!r} -- type 'help'")

    async def _watch(self) -> None:
        """
        Poll a watchlist file so an external scanner can drive the symbol set.

        The file is read as the desired watchlist rather than an append-only log, which keeps it
        idempotent: a scanner can rewrite it wholesale and we only act on the difference. An empty
        parse is ignored rather than treated as "drop everything", because it is far more likely to
        be a half-written file than a real instruction.
        """
        path = Path(self.args.watch_file)
        _log(f"Watching {path} every {self.args.watch_interval:g}s for symbols.")
        while not self._stop.is_set():
            await asyncio.sleep(self.args.watch_interval)
            try:
                if not path.exists():
                    continue
                mtime = path.stat().st_mtime
                if mtime == self._watch_mtime:
                    continue
                self._watch_mtime = mtime
                desired = parse_watchlist(path)
            except OSError:
                continue

            if not desired:
                continue
            for sym in desired:
                if sym in self.active:
                    continue
                if len(self.active) >= self.cap:
                    _log(f"  {path.name}: {sym} not added, depth cap reached ({self.cap})")
                    break
                await self.subscribe(sym)
            if self.args.watch_drop:
                for sym in [s for s in self.active if s not in desired]:
                    self.unsubscribe(sym)

    async def _heartbeat(self, stop_at: Optional[datetime]) -> None:
        last_report = time.monotonic()
        last_flush = time.monotonic()
        while not self._stop.is_set():
            await asyncio.sleep(0.25)
            if not self._ib.isConnected():
                _log("Lost connection to TWS; stopping (spool is intact, use --finalize-only).")
                break
            if stop_at is not None and datetime.now(UTC) >= stop_at:
                _log("Reached session end time.")
                break
            now_ns = time.time_ns()
            if self._interval_ns:
                for rec in self.recorders.values():
                    rec.flush_dirty(now_ns)
            if time.monotonic() - last_flush >= self.args.flush_seconds:
                last_flush = time.monotonic()
                for rec in self.recorders.values():
                    rec.flush()
            if self.args.report_seconds and time.monotonic() - last_report >= self.args.report_seconds:
                last_report = time.monotonic()
                if self.recorders:
                    summary = "  ".join(
                        f"{s}: {self.recorders[s].book_rows:,}bk/{self.recorders[s].trade_rows:,}tr"
                        for s in sorted(self.active)
                    )
                    _log(f"  {summary or 'idle (no symbols subscribed)'}")
        self.stop()

    # -- lifecycle -----------------------------------------------------------------------------

    async def run(self) -> None:
        from ib_async import IB

        ib = IB()
        self._ib = ib
        _log(f"Connecting to {self.args.host}:{self.args.port} (clientId={self.args.client_id})")
        await ib.connectAsync(
            self.args.host, self.args.port, clientId=self.args.client_id, **_CONNECT_READONLY
        )
        _log(f"Connected to TWS/Gateway (server v{ib.client.serverVersion()}).")

        ib.errorEvent += self._on_error
        ib.reqMarketDataType(1)  # live data only; delayed data would silently poison the capture
        ib.pendingTickersEvent += self._on_tickers

        for sym in self.args.symbols:
            await self.subscribe(sym)

        stop_at = self._session_end()
        if stop_at is not None:
            _log(f"Recording until {stop_at.astimezone(ET).strftime('%H:%M:%S')} ET (Ctrl-C to stop early)")

        tasks = [asyncio.create_task(self._heartbeat(stop_at))]
        if self.args.console:
            tasks.append(asyncio.create_task(self._console()))
        if self.args.watch_file:
            tasks.append(asyncio.create_task(self._watch()))
        if not self.args.symbols and not self.args.console and not self.args.watch_file:
            _log("warning: no symbols and no way to add any. Use --symbols or --watch-file.")

        try:
            await self._stop.wait()
        finally:
            for task in tasks:
                task.cancel()
            _log("Stopping subscriptions...")
            for sym in list(self.active):
                self.unsubscribe(sym)
            ib.disconnect()
            for rec in self.recorders.values():
                rec.close()
                _log(f"  {rec.symbol}: spooled {rec.book_rows:,} snapshots, {rec.trade_rows:,} trades")

    def _on_tickers(self, tickers: Iterable[Any]) -> None:
        ts_local_ns = time.time_ns()
        for ticker in tickers:
            contract = getattr(ticker, "contract", None)
            rec = self._by_conid.get(getattr(contract, "conId", -1))
            if rec is None:
                continue

            for tick in getattr(ticker, "tickByTicks", ()):
                price = getattr(tick, "price", None)
                if price is None:
                    continue  # BidAsk/MidPoint ticks carry no trade print
                tick_time = getattr(tick, "time", None)
                ts_exch_ns = int(tick_time.timestamp()) * NS_PER_SEC if tick_time else 0
                rec.on_trade(
                    ts_local_ns,
                    ts_exch_ns,
                    float(price),
                    int(float(getattr(tick, "size", 0) or 0)),
                    str(getattr(tick, "exchange", "") or ""),
                )

            if getattr(ticker, "domTicks", None):
                rec.on_book(ts_local_ns, ticker.domBids, ticker.domAsks)

    def _on_error(self, reqId: int, code: int, msg: str, contract: Any) -> None:
        # 2104/2106/2158 are routine "market data farm is connected" notices.
        if code in (2104, 2106, 2107, 2158, 2119):
            return
        _log(f"  IB error {code} (reqId={reqId}): {msg}")
        if code == 309:
            _log("  -> Too many depth subscriptions. Default allowance is 3; see --max-depth-subs.")
        elif code in (354, 10089, 10090):
            _log("  -> Missing market data subscription. API depth needs TotalView *and* TotalView EDS.")

    def _session_end(self) -> Optional[datetime]:
        if not self.args.end:
            return None
        hh, mm = (int(x) for x in self.args.end.split(":")[:2])
        end_et = datetime.now(ET).replace(hour=hh, minute=mm, second=0, microsecond=0)
        if end_et <= datetime.now(ET):
            return None
        return end_et.astimezone(UTC)

    def stop(self) -> None:
        self._stop.set()


async def _wait_for_start(start: Optional[str]) -> None:
    if not start:
        return
    hh, mm = (int(x) for x in start.split(":")[:2])
    target = datetime.now(ET).replace(hour=hh, minute=mm, second=0, microsecond=0)
    now = datetime.now(ET)
    if target <= now:
        return
    wait_s = (target - now).total_seconds()
    _log(f"Waiting {wait_s / 60:.1f} min until {start} ET...")
    await asyncio.sleep(wait_s)


async def record(args: argparse.Namespace, day: str, spool_dir: Path) -> None:
    await _wait_for_start(args.start)
    session = IBKRSession(args, day, spool_dir)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, session.stop)
        except NotImplementedError:
            pass

    await session.run()


# ----------------------------------------------------------------------------------------------
# Connection probe
# ----------------------------------------------------------------------------------------------


async def probe(args: argparse.Namespace) -> int:
    """
    Check that TWS and the market data entitlements actually work, without recording anything.

    Run this before trusting a session. It answers the questions that otherwise only show up as an
    empty parquet file hours later: is the API port open, is the contract resolvable, does depth
    arrive, does the tape arrive, and how many distinct price levels do we really get after the
    per-market-maker rows are aggregated.
    """
    from ib_async import IB, Stock

    symbol = (args.probe or "").strip().upper()
    ib = IB()
    _log(f"Connecting to {args.host}:{args.port} (clientId={args.client_id})")
    try:
        await ib.connectAsync(args.host, args.port, clientId=args.client_id, **_CONNECT_READONLY)
    except Exception as exc:  # noqa: BLE001 - surface the cause with actionable guidance
        _log(f"FAILED to connect: {exc}")
        _log("  Check: TWS/Gateway running, API enabled in Global Configuration > API > Settings,")
        _log("  'Enable ActiveX and Socket Clients' ticked, and the socket port matches --port.")
        return 1

    accounts = ib.managedAccounts()
    _log(f"Connected. Server v{ib.client.serverVersion()}, accounts: {accounts}")
    if any(a.startswith("DU") for a in accounts):
        _log("  NOTE: this is a paper account. Paper logins carry no market data entitlements;")
        _log("  connect to the live login (its data subscriptions work for recording).")

    entitlements: Dict[str, Tuple[Dict[str, List[str]], Dict[str, List[str]]]] = {}

    def on_err(reqId: int, code: int, msg: str, c: Any) -> None:
        if code == 2152:
            entitlements["2152"] = parse_entitlements(msg)
            return
        if code in (2104, 2106, 2107, 2158, 2119):
            return
        _log(f"  IB error {code}: {msg}")

    ib.errorEvent += on_err
    ib.reqMarketDataType(1)

    try:
        exchanges = await ib.reqMktDepthExchangesAsync()
        venues = {d.exchange for d in exchanges if d.secType == "STK"}
        # This lists what IBKR offers depth on, NOT what this login may see. Entitlements come
        # from error 2152 below, which is the only statement that reflects actual subscriptions.
        _log(f"IBKR offers stock depth on {len(venues)} venues (entitlement checked separately).")
    except Exception as exc:  # noqa: BLE001 - informational only
        _log(f"Could not list depth exchanges: {exc}")

    qualified = [c for c in await ib.qualifyContractsAsync(Stock(symbol, "SMART", "USD")) if getattr(c, "conId", 0)]
    if not qualified:
        _log(f"Could not qualify {symbol}; check the ticker.")
        ib.disconnect()
        return 1
    contract = qualified[0]
    _log(f"Resolved {symbol}: conId={contract.conId} primaryExchange={contract.primaryExchange}")

    ticker = ib.reqMktDepth(contract, numRows=args.depth_rows, isSmartDepth=args.smart_depth)
    ib.reqTickByTickData(contract, args.tick_type, 0, False)
    _log(f"Sampling {args.probe_seconds}s of depth ({args.depth_rows} rows) and {args.tick_type}...")

    depth_updates = 0
    trades = 0
    makers: set = set()
    last_prints: List[str] = []

    def on_tickers(tickers: Iterable[Any]) -> None:
        nonlocal depth_updates, trades
        for t in tickers:
            if getattr(t, "contract", None) is not contract:
                continue
            depth_updates += len(getattr(t, "domTicks", ()) or ())
            for row in list(getattr(t, "domBids", ())) + list(getattr(t, "domAsks", ())):
                if getattr(row, "marketMaker", ""):
                    makers.add(row.marketMaker)
            for tick in getattr(t, "tickByTicks", ()):
                if getattr(tick, "price", None) is None:
                    continue
                trades += 1
                last_prints.append(f"{tick.time:%H:%M:%S} {float(tick.price):>9.4f} x {int(float(tick.size)):<6} {tick.exchange}")
                del last_prints[:-5]

    ib.pendingTickersEvent += on_tickers
    await asyncio.sleep(args.probe_seconds)
    ib.pendingTickersEvent -= on_tickers

    bids = aggregate_levels(ticker.domBids, descending=True)
    asks = aggregate_levels(ticker.domAsks, descending=False)

    print()
    _log("=== RESULTS ===")

    entitled_depth: List[str] = []
    if "2152" in entitlements:
        have, missing = entitlements["2152"]
        entitled_depth = have.get("Depth", [])
        _log("market data entitlements (per IB error 2152):")
        _log(f"    entitled  Depth: {', '.join(entitled_depth) or '(none)'}")
        _log(f"    entitled  Top:   {', '.join(have.get('Top', [])) or '(none)'}")
        if missing.get("Depth"):
            _log(f"    MISSING   Depth: {', '.join(missing['Depth'])}")
        if missing.get("Top"):
            _log(f"    MISSING   Top:   {', '.join(missing['Top'])}")

    _log(f"depth updates: {depth_updates:,}    trade prints: {trades:,}")
    _log(f"raw depth rows: {len(ticker.domBids)} bid / {len(ticker.domAsks)} ask")
    _log(f"distinct price levels after aggregation: {len(bids)} bid / {len(asks)} ask")
    if makers:
        _log(f"market makers / venues seen: {len(makers)} -> {sorted(makers)[:12]}")
    if bids or asks:
        _log("book (aggregated, top 5):")
        for i in range(5):
            b = f"{bids[i][0]:>9.4f} x {bids[i][1]:<7}" if i < len(bids) else " " * 19
            a = f"{asks[i][0]:>9.4f} x {asks[i][1]:<7}" if i < len(asks) else ""
            _log(f"    {b} | {a}")
    if last_prints:
        _log("last prints:")
        for line in last_prints:
            _log(f"    {line}")

    ok = True
    if not entitled_depth and "2152" in entitlements:
        ok = False
        _log("PROBLEM: this login has no US equity depth entitlement, so L2 cannot be recorded.")
        _log("  Subscribe in Account Management > Settings > Market Data Subscriptions:")
        _log("    NASDAQ (Network C/UTP) L1 .................. $1.50/mo   (Nasdaq-listed tape)")
        _log("    NYSE (Network A/CTA) L1 ................... $1.50/mo   (NYSE-listed tape)")
        _log("    NYSE American/BATS/ARCA/IEX (Network B) L1 . $1.50/mo   (AMEX/ARCA-listed tape)")
        _log("    NASDAQ TotalView-OpenView ................. $16.50/mo  (the actual L2 book)")
        _log("    NASDAQ TotalView-OpenView EDS ............. $1.00/mo   (REQUIRED for API access)")
        _log("  Without EDS, Nasdaq data does not reach the API at all, even with TotalView.")
    elif depth_updates == 0:
        ok = False
        _log("PROBLEM: entitled to depth but none arrived. Likely the market is closed, or this")
        _log("  symbol's venue is not in the entitled list above. Try --no-smart-depth.")
    if trades == 0:
        _log("NOTE: no trade prints. Normal outside market hours, or missing L1 for this venue.")
    if len(bids) < args.depth_rows and len(ticker.domBids) >= args.depth_rows:
        _log(f"NOTE: {len(ticker.domBids)} raw rows collapsed to {len(bids)} price levels.")
        _log(f"  Raise --depth-rows (20-40) to fill all {BOOK_DEPTH} levels the Simulator shows.")

    try:
        ib.cancelMktDepth(contract, isSmartDepth=args.smart_depth)
        ib.cancelTickByTickData(contract, args.tick_type)
    except Exception:  # noqa: BLE001 - teardown detail is not worth failing the probe over
        pass
    ib.disconnect()
    _log("Probe OK -- the recorder should work with these settings." if ok else "Probe found problems (above).")
    return 0 if ok else 1


# ----------------------------------------------------------------------------------------------
# Self test
# ----------------------------------------------------------------------------------------------


@dataclass
class _FakeLevel:
    price: float
    size: int
    marketMaker: str = "TEST"


def selftest(
    out_dir: Path, day: str, symbols: Sequence[str], seconds: int = 120, *,
    smart_depth: bool = True, tick_type: str = "AllLast",
) -> None:
    """
    Drive the full spool -> finalize -> parquet path with synthetic data.

    This exercises everything except the IB callbacks themselves, which is what makes it useful:
    schema correctness, the merge logic, bar building and catalog discovery are all verifiable
    without market hours or a TWS connection.
    """
    _log(f"Self-test: synthesizing {seconds}s for {list(symbols)} into {out_dir}")
    spool_dir = out_dir / SPOOL_DIRNAME / day
    if spool_dir.exists():
        shutil.rmtree(spool_dir)

    rng = random.Random(7)
    base_ns = int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=ET).timestamp()) * NS_PER_SEC
    base_ns += 8 * 3600 * NS_PER_SEC  # 08:00 ET
    latency_ns = 45_000_000  # pretend the feed runs 45ms behind

    for si, sym in enumerate(symbols):
        rec = SymbolRecorder(sym, spool_dir, smart_depth=smart_depth, tick_type=tick_type)
        price = 3.0 + si
        for sec in range(seconds):
            for _ in range(rng.randint(3, 12)):
                frac = rng.random()
                true_ns = base_ns + sec * NS_PER_SEC + int(frac * NS_PER_SEC)
                local_ns = true_ns + latency_ns
                price = max(0.5, round(price + rng.uniform(-0.02, 0.02), 4))

                # Several MPID rows share a price, exactly as an IBKR depth feed delivers them.
                bids = [
                    _FakeLevel(round(price - 0.01 * (i // 2), 4), rng.randint(100, 900))
                    for i in range(14)
                ]
                asks = [
                    _FakeLevel(round(price + 0.01 + 0.01 * (i // 2), 4), rng.randint(100, 900))
                    for i in range(14)
                ]
                rec.on_book(local_ns, bids, asks)
                rec.on_trade(
                    local_ns,
                    (true_ns // NS_PER_SEC) * NS_PER_SEC,
                    price,
                    rng.choice([100, 200, 300, 500]),
                    "NASDAQ",
                )
        rec.close()
        _log(f"  {sym}: spooled {rec.book_rows:,} snapshots, {rec.trade_rows:,} trades")

    finalize(out_dir, day, symbols)
    _verify(out_dir, day, symbols)


def _verify(out_dir: Path, day: str, symbols: Sequence[str]) -> None:
    _log("Verifying output against the Simulator's expectations...")
    # Only the columns the Simulator actually reads are checked: a day file merged alongside
    # Databento data legitimately carries extra columns beyond our canonical schema.
    expected = {
        market.BOOK: (MBP10_SCHEMA, MBP10_REQUIRED),
        market.TAPE: (TRADES_SCHEMA, TRADES_REQUIRED),
        "ohlcv-1s": (OHLCV_1S_SCHEMA, OHLCV_REQUIRED),
    }
    ok = True
    for kind, (schema, required) in expected.items():
        path = market.resolve(out_dir, day, kind)
        name = path.name
        if not path.exists():
            _log(f"  MISSING {name}")
            ok = False
            continue
        actual = pq.ParquetFile(path).schema_arrow
        for col in required:
            want = schema.field(col).type
            got = actual.field(col) if col in actual.names else None
            if got is None or got.type != want:
                _log(f"  {name}: column {col} expected {want}, got {got.type if got else 'MISSING'}")
                ok = False
        ts = pc.cast(pq.read_table(path, columns=["ts_event"])["ts_event"], pa.int64()).to_pylist()
        if ts != sorted(ts):
            _log(f"  {name}: ts_event is not sorted ascending")
            ok = False

    for tf in ("10s", "1m", "5m"):
        p = market.resolve(out_dir, day, f"ohlcv-{tf}")
        if not p.exists():
            _log(f"  MISSING ohlcv-{tf}")
            ok = False

    sys.path.insert(0, str(PROJECT_ROOT / "Simulator"))
    try:
        from DataCatalog import scan_catalog

        found = {(i.symbol, i.day) for i in scan_catalog(out_dir)}
        for sym in symbols:
            if (sym, day) in found:
                _log(f"  catalog discovers {sym} {day}")
            else:
                _log(f"  catalog MISSED {sym} {day}")
                ok = False
    except ImportError as exc:
        _log(f"  could not import DataCatalog: {exc}")

    _log("Self-test PASSED" if ok else "Self-test FAILED")
    if not ok:
        raise SystemExit(1)


# ----------------------------------------------------------------------------------------------
# CLI
# ----------------------------------------------------------------------------------------------


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Record live IBKR Level 2 + Time & Sales into Simulator-compatible parquet.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument(
        "--symbols",
        default="",
        help="Comma-separated tickers to start with. Optional -- symbols can be added live",
    )
    p.add_argument("--out-dir", type=Path, default=DATA_DIR_DEFAULT, help="Where the Simulator reads parquet")
    p.add_argument("--day", default="", help="Session date YYYY-MM-DD (default: today in ET)")

    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=7497, help="7497 TWS paper, 7496 TWS live, 4002/4001 Gateway")
    p.add_argument("--client-id", type=int, default=17)

    p.add_argument("--start", default="", help="Wait until this ET time before recording, e.g. 07:00")
    p.add_argument("--end", default="", help="Stop recording at this ET time, e.g. 10:30")

    p.add_argument(
        "--depth-rows",
        type=int,
        default=10,
        help="Depth rows to request. On MPID feeds several rows share a price, so 20-40 gives "
        "fuller coverage of 10 distinct price levels -- lower it if TWS rejects the request",
    )
    p.add_argument(
        "--smart-depth",
        action=argparse.BooleanOptionalAction,
        help="Request aggregated depth (default); --no-smart-depth requests single-venue depth",
    )
    p.add_argument("--tick-type", choices=["Last", "AllLast"], help="Trade feed (default: AllLast)")
    p.add_argument(
        "--snapshot-ms",
        type=float,
        default=0.0,
        help="Minimum ms between book snapshots (0 = every change). Raise to shrink output",
    )
    p.add_argument(
        "--flush-seconds",
        type=float,
        default=2.0,
        help="How often buffered rows are pushed to the spool; bounds data loss on an unclean exit",
    )
    p.add_argument(
        "--max-depth-subs",
        type=int,
        default=3,
        help="Guard against IB error 309. The default market data allowance permits 3",
    )
    p.add_argument(
        "--clock",
        dest="clock_mode",
        default="clamped",
        choices=["clamped", "local", "exchange"],
        help="How trade timestamps are resolved; see resolve_timestamps() for the trade-offs",
    )

    live = p.add_argument_group("adding symbols while recording")
    live.add_argument(
        "--watch-file",
        default="",
        help="Poll this file for the desired symbol list so a scanner can drive the session",
    )
    live.add_argument("--watch-interval", type=float, default=1.0, help="Seconds between watch-file polls")
    live.add_argument(
        "--watch-drop",
        action="store_true",
        help="Also stop symbols that disappear from the watch file (off by default, so a "
        "scanner rewriting its file cannot silently end a recording)",
    )
    live.add_argument(
        "--no-console",
        dest="console",
        action="store_false",
        help="Disable the interactive stdin console (use when running detached)",
    )
    live.add_argument(
        "--report-seconds", type=float, default=60.0, help="Seconds between progress lines (0 = never)"
    )

    p.add_argument("--finalize-only", action="store_true", help="Rebuild parquet from an existing spool")
    p.add_argument("--selftest", action="store_true", help="Synthesize data and verify the write path")
    p.add_argument(
        "--probe",
        default="",
        help="Connectivity/entitlement check on one symbol, recording nothing, e.g. --probe AAPL",
    )
    p.add_argument("--probe-seconds", type=float, default=20.0, help="How long --probe samples data")

    args = p.parse_args(argv)
    if not args.finalize_only or args.selftest or args.probe:
        if args.smart_depth is None:
            args.smart_depth = True
        if args.tick_type is None:
            args.tick_type = "AllLast"
    args.symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    if not args.day:
        args.day = datetime.now(ET).strftime("%Y-%m-%d")
    return args


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)

    if args.selftest or not (args.probe or args.finalize_only):
        _output_paths(args.out_dir, args.day, *_subscription_sources(args.smart_depth, args.tick_type))

    if args.selftest:
        selftest(args.out_dir, args.day, args.symbols or ["TEST", "TSTB"],
                 smart_depth=args.smart_depth, tick_type=args.tick_type)
        return 0

    if args.probe:
        return asyncio.run(probe(args))

    spool_dir = args.out_dir / SPOOL_DIRNAME / args.day

    if args.finalize_only:
        # No --symbols means "everything in the spool", which is the norm after an interactive run.
        finalize(args.out_dir, args.day, args.symbols, clock_mode=args.clock_mode,
                 smart_depth=args.smart_depth, tick_type=args.tick_type)
        return 0

    if len(args.symbols) > args.max_depth_subs:
        _log(
            f"Refusing to start with {len(args.symbols)} symbols: IBKR allows "
            f"{args.max_depth_subs} concurrent depth requests. Raise --max-depth-subs only if "
            f"your market data line allowance actually supports it."
        )
        return 2

    try:
        asyncio.run(record(args, args.day, spool_dir))
    except KeyboardInterrupt:
        _log("Interrupted.")
    except Exception as exc:  # noqa: BLE001 - always try to salvage the spool into parquet
        _log(f"Recording failed: {exc}")
        finalize(args.out_dir, args.day, clock_mode=args.clock_mode)
        return 1

    finalize(args.out_dir, args.day, clock_mode=args.clock_mode)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
